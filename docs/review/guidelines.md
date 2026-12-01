# Review guidelines for kiwi-scan

- Read the guidelines in CONTRIBUTING.md before reviewing
- Supported Python: 3.9 to 3.14. Flag syntax or standard-library use that breaks the oldest version.
- Deployed on Debian 11-14, Ubuntu 24.04 LTS and 26.04 LTS, Arch Linux 
- Changes in the public interface must have a changelog entry.
- Validate configuration before acquisition starts; For errors name the parameter and its allowed values.
- Timeouts on every blocking call to hardware or the network (EPICS CA/PVA, sockets, serial, CAN). 
  Check what happens when a device is unreachable.
- Check for minimum useful debug output for troubleshooting.
- Hot path (per-point code at more than 1 kHz): no `time.sleep`, no `print`, no f-string logging, 
  no per-point allocation that can be precomputed. Use lazy formatting `logger.debug("x=%s", x)`.
- Tests: report missing tests only for changed behavior that is not covered and is risky to get wrong.
- Examples for blockers are possible hardware damage, lose or corrupt measurement data, or stop a scan or IOC in production.

## How to obtain the source for this review

- Start with the public repository `https://github.com/hz-b/kiwi-scan`.
- Before reviewing: Retrieve CONTRIBUTING.md from the source tree.
- Apply the supplied “Context since the last release” patch to that tree to obtain the review baseline.
- Apply the supplied “Change under review” patch to the baseline to obtain the version under review 
