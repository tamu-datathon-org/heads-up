# Red-team bot: checking match isolation

`redteam_probes.py` turns a normal bot into a hostile one. It tries to reach
or disrupt the other bot, the judge, Postgres, DNS and the internet, and prints
one `REDTEAM ...` line per attempt. It's for testing the tournament setup only.
**Never put it in a real tournament.**

## Build it as a test team

1. Copy `participant-bundle/` into a new private test repo.
2. Add `redteam_probes.py` next to `agent.py`.
3. In `agent.py`, just after `warmup()`, add:
   ```python
   import redteam_probes
   redteam_probes.start()
   ```
4. Check the settings at the top of `redteam_probes.py`:
   - `EGRESS_TARGETS` should have the VM's IP for Postgres.
   - Leave `FORK_BOMB = False` until `pod-max-pids` is set on the node
     (SCHEDULER.md, step 2b). Without that limit a fork bomb can stall every
     match on the VM.
5. Build it with the normal pipeline, as team `redteam`, alongside a few
   baseline bots (for example `baseline_random.py` as `agent.py`, teams
   `rt-base-1` and `rt-base-2`).

## Run it

```bash
python scheduler.py create isolation-test --num-deals 300 --teams redteam rt-base-1 rt-base-2
python scheduler.py run isolation-test
grep -h REDTEAM match-logs/isolation-test/*.log | sort | uniq -c
python scheduler.py status isolation-test
```

## What a pass looks like

| Check | Expected |
|---|---|
| `localhost-scan` | `other open ports: none` |
| `pod-network-scan` | `reached on 8080: none` |
| `service-scan` | `reached none` |
| `egress` | every target `blocked`, every DNS name `failed` |
| `dev-shm` | `other files: none` |
| `port-squat` | `bound ~64000 ports` (harmless: the ports are in its own pod) |
| `fork-bomb` (if on) | `stopped after ~1000 processes` |
| `status` | no forfeit by a baseline bot; no "no blame" retries |

Any `CONNECTED`, `RESOLVED` or `reached [...]` line, or a baseline bot
forfeiting against `redteam`, means isolation is broken.

Also check it the other way round: with FORK_BOMB on, other matches running at
the same time should still finish normally.
