---
title: "Operations"
weight: 80
description: "Running a Netsy cluster with its guarantees and assumptions"
---

# Operations

## Keep Clocks in Sync

Netsy picks its Elector with [s3lect](https://github.com/podplane/s3lect), which uses timestamps in object storage to tell when the Elector has stopped. 

Run clock synchronization using Network Time Protocol (NTP), on every Node, and use the same kind of time source everywhere. Some providers, including AWS and Google, spread leap seconds over a day, while most public NTP servers jump by a second.

Netsy tolerates Node clocks up to about 8 seconds apart using default settings. Beyond that, a Node whose clock runs ahead could take over as Elector before the old one has stopped.

Synchronized clocks are normally within milliseconds of each other, so this only happens when sync is broken. Alert when a Node loses sync or drifts more than a few hundred milliseconds, and start Netsy only once the clock has synced, for example after `time-sync.target`.

Clock drift can't give two Nodes the Elector role at once. Nodes reject cluster state from any Elector older than the newest they've seen, however far clocks drift.

## Never Delete the Elector Lockfile

Don't delete `leader/elector.json` in the bucket (under `key_prefix`, if one is set) while the cluster is running.

Each new Elector gets a higher term from that file, and Nodes reject cluster state from an Elector whose term is lower than one they've already seen. Deleting the file starts the terms again from 1, so running Nodes reject the new Elector until they restart.

If you need to delete it, stop every Node first.
