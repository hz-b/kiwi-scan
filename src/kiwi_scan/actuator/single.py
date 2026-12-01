# SPDX-FileCopyrightText: 2026 Helmholtz-Zentrum Berlin für Materialien und Energie GmbH
# SPDX-License-Identifier: MIT

import logging
import math
import threading
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from kiwi_scan.datamodels import ActuatorConfig

logger = logging.getLogger(__name__)


def _close_created_pvs(pvs: Sequence[Any]) -> None:
    """Release only channels successfully created by a failed constructor."""
    for pv in reversed(pvs):
        try:
            close = getattr(pv, "close", None)
            if not callable(close):
                close = getattr(pv, "disconnect", None)
            if callable(close):
                close()
        except Exception:
            # Cleanup must not replace the original construction error.
            logger.debug("Failed to release a partially initialized PV", exc_info=True)


@dataclass(frozen=True)
class PvEvent:
    """
    Representation of one PV update.
    This decouples from the raw pyepics callback kwargs.
    """
    pvname: str
    value: Any
    source: Optional[str] = None

    # Time
    timestamp: Optional[float] = None   # seconds since epoch (float)
    posixseconds: Optional[int] = None
    nanoseconds: Optional[int] = None

    # Alarm / status
    severity: Optional[int] = None
    status: Optional[int] = None
    
    # Anything else provided by the backend
    raw: Mapping[str, Any] = field(default_factory=dict)

MonitorCallback = Callable[[PvEvent], None]

# TODO: name property
class AbstractActuator(ABC):
    """
    Defines the interface for an actuator.
    """

    def __init__(self, config: ActuatorConfig):
        self.config = config
        # Expose common config parameters
        self.backlash: float = config.backlash
        self.in_position_band: float = config.in_position_band
        self.dwell_time: float = config.dwell_time
        self.ready_value: Any = config.ready_value
        self.startup_timeout: float = config.startup_timeout
        self.q_delay: float = config.queueing_delay

        # --- Monitoring  -----------------------
        self._monitors: dict[str, Any] = {}                 # pvname -> backend monitor object (e.g. EpicsPV)
        self._monitor_callbacks: dict[str, list[MonitorCallback]] = {}
        self._last_events: dict[str, PvEvent] = {}
        self._monitor_lock = threading.RLock()

    def set_queueing_delay(self, delay: float) -> None:
        """Set the runtime command delay in seconds.

        Configure delays before starting commands. Backends override this
        method to update their already-created output channels as well.
        """
        delay = float(delay)
        if not math.isfinite(delay) or delay < 0.0:
            raise ValueError("queueing_delay must be finite and non-negative")
        self.q_delay = delay
        logger.debug("%s queueing delay set to %.6g s", type(self).__name__, delay)

    # --------------------- monitor/event helpers ----------------------------

    def supports_monitors(self) -> bool:
        """Override in backends that can subscribe to PV updates (e.g. EPICS)."""
        return False

    def add_monitor(self, pvname: str, user_callback: Optional[MonitorCallback] = None, **kwargs) -> Any:
        """
        Subscribe to PV updates. Concrete backends (EpicsActuator) should override.
        Returns a backend-specific monitor handle/object (e.g. EpicsPV).
        """
        raise NotImplementedError(f"{self.__class__.__name__} does not support PV monitors")

    def remove_monitor(self, pvname: str) -> None:
        """
        Remove/close a monitor subscription for pvname if supported by backend.
        Concrete backends should override if they can actually clear CA subscriptions.
        """
        with self._monitor_lock:
            self._monitors.pop(pvname, None)
            self._monitor_callbacks.pop(pvname, None)
            self._last_events.pop(pvname, None)

    def clear_monitors(self) -> None:
        """Remove all monitors."""
        with self._monitor_lock:
            pvs = list(self._monitors.keys())
        for pv in pvs:
            self.remove_monitor(pv)

    def close(self) -> None:
        """Release backend resources. Backends owning PVs override; default removes all monitors."""
        self.clear_monitors()

    def on_pv_event(self, pvname: str, cb: MonitorCallback) -> None:
        """Register an additional listener for pvname (even if monitor already exists)."""
        with self._monitor_lock:
            self._monitor_callbacks.setdefault(pvname, []).append(cb)

    def get_last_event(self, pvname: str) -> Optional[PvEvent]:
        with self._monitor_lock:
            return self._last_events.get(pvname)

    def _dispatch_pv_update(self, pvname: str, value: Any, **kw: Any) -> PvEvent:
        """
        Backend-facing entry point: call this from EPICS callbacks.
        Stores last event and notifies listeners.
        """
        ev = PvEvent(
            pvname=pvname,
            value=value,
            timestamp=kw.get("timestamp", None),
            posixseconds=kw.get("posixseconds", None),
            nanoseconds=kw.get("nanoseconds", None),
            severity=kw.get("severity", None),
            status=kw.get("status", None),
            source=kw.get("source", None),
            raw=dict(kw) if kw else {},
        )

        with self._monitor_lock:
            self._last_events[pvname] = ev
            listeners = list(self._monitor_callbacks.get(pvname, []))

        # Call listeners outside the lock
        for cb in listeners:
            try:
                cb(ev)
            except Exception:
                # Keep it non-fatal: monitor callbacks must never kill control logic
                logger.exception(f"Monitor callback failed for {pvname}")

        return ev
    @property
    @abstractmethod
    def pvname(self) -> str:
        """The primary PV name for the actuator."""

    @property
    @abstractmethod
    def rbv(self) -> Optional[Any]:
        """Read-back value shortcut property."""

    @rbv.setter
    @abstractmethod
    def rbv(self, value: Any) -> None:
        """Read-back value shortcut property setter."""

    @property
    @abstractmethod
    def cmdv(self) -> Optional[Any]:
        """Commanded value shortcut property."""

    @cmdv.setter
    @abstractmethod
    def cmdv(self, value: Any) -> None:
        """Commanded value shortcut property setter."""

    @abstractmethod
    def set_velocity(self, velocity: float) -> None:
        """Set the actuator velocity (for move and jog)."""

    @abstractmethod
    def get_velocity(self) -> Optional[float]:
        """Get the current actuator velocity."""

    @abstractmethod
    def move(self, position: float) -> None:
        """Issue a move command without waiting."""

    @abstractmethod
    def rel_move(self, delta: float) -> None:
        """Issue a *relative* move command without waiting (incremental move)."""

    @abstractmethod
    def run_move(
        self,
        position: float,
        sync: bool = True,
        wait_startup: bool = False,
    ) -> None:
        """Move the actuator, optionally waiting for startup or completion."""

    @abstractmethod
    def run_rel_move(
        self,
        delta: float,
        sync: bool = True,
        wait_startup: bool = False,
    ) -> None:
        """Relative move, optionally waiting for startup or completion."""

    @abstractmethod
    def jog(self, velocity: float, sync: bool = True) -> Optional[bool]:
        """
        Return values:
        ``False`` reports a rejected command. Legacy backends may return
        ``None`` on success; communication errors may also raise exceptions.
        """

    @abstractmethod
    def is_ready(self) -> bool:
        """Return True if actuator is ready (not is_movingy())."""
    
    def is_moving(self) -> bool:
        return not self.is_ready()

    @abstractmethod
    def is_in_position(self, target: float, in_position_band: float) -> bool:
        """Check if readback is within band of target."""

    @abstractmethod
    def wait_for_startup(
        self,
        stop_event: Optional[threading.Event] = None,
    ) -> bool:
        """Block until actuator motion startup is observed."""

    @abstractmethod
    def wait_until_done(self, position: float) -> None:
        """Block until actuator has reached target."""

    @abstractmethod
    def stop(self) -> None:
        """Stop motion immediately."""
