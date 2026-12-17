# P7 tokens and publish

Gate (local, quiet host recommended):

```bash
cd bench/baseline/go-edefc7c
ENGINE=rust RUN_ID=p7-tokens-and-publish ROUNDS=5 ./all.sh
```

Primary cell: `ws-n100-rate1000` p50 ≤ 0.53 ms (trunk median 0.51 ms).