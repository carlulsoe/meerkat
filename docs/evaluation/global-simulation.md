# Deterministic Global And Scale Evaluation

Run:

```bash
scripts/evaluate-global.sh
```

The command emits a deterministic JSON report. It combines two different evidence types and deliberately does not blur them:

- Scale/fault rows execute the production recorder and simulator proposer transitions at 3, 5, 9, 25, and 50 replicas. Each row checks progress with the largest crash minority, blocking once fewer than a majority remain, progress after healing, and agreement between competing proposers using reversed quorum delivery orders.
- WAN latency rows are arithmetic over an explicit synthetic RTT matrix for the paper's Tokyo, Mumbai, Singapore, Ireland, and São Paulo topology. They are model outputs, not wall-clock measurements, throughput results, or a reproduction of either source's deployment.

The checked-in model currently reports:

| Replicas | Quorum | Max crashes with progress | Crashes that remove quorum | Competing agreement | Healed progress |
| ---: | ---: | ---: | ---: | :---: | :---: |
| 3 | 2 | 1 | 2 | yes | yes |
| 5 | 3 | 2 | 3 | yes | yes |
| 9 | 5 | 4 | 5 | yes | yes |
| 25 | 13 | 12 | 13 | yes | yes |
| 50 | 26 | 24 | 25 | yes | yes |

For the serialized RTT inputs, the model produces 110ms for a healthy leader, 610ms for a leader with a 500ms penalty and no hedge, 290ms with the 25ms staggered hedge schedule, and 415ms when the initial leader is crashed. With three of five replicas crashed, it reports no completion. These values explain the model; they are not performance promises.

This closes the local reproducibility gap for source-shaped scale and fault scenarios. Actual global validation still requires deploying the release build across real fault domains, recording resource/throughput/latency distributions, and publishing the environment and raw observations.
