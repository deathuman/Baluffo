## [0.3.073] - 2026-12-05

### Changed

- Every file in a release is now named from one checked-in list. The Windows portable ZIP, the ship recovery ZIP, the Windows and Linux update manifests and the Linux AppImage all take their names from that list, so a rename moves every build and publish step together instead of leaving one of them writing or uploading an older name. The ship recovery ZIP is now written by the ship bundle build itself rather than by the publish workflow afterwards, and the Linux update rehearsal names its second AppImage the same way.
