# Research program: synthetic sensitivity analysis

## Question A: risk versus initial inventory

30 daily integer demands of 5..15 from identical index-derived pseudo-random inputs; test 300, 315, 330 initial units (`stockout`, `stockout_mid`, `stockout_buffer`). Estimate fraction of periods with total demand above initial capacity. Select lowest tested capacity with risk <=10%, if one exists. This is a discrete toy policy comparison, not a real replenishment system or optimized continuous solution. No business records, fitted distributions, costs or human data. All scenarios use common trial indices. No independent empirical validation or probabilistic confidence claim.

## Question B: adoption sensitivity

32-agent ring, four neighbors, synchronous irreversible adoption, maximum 12 steps or fixed point. Compare threshold 2, threshold 3, and threshold 2 with additional domain-separated pseudo-random seeds (union of two approximate Bernoulli-1/4 masks). Outcome: mean final active fraction. Same initial baseline seeds for paired trials. This tests algorithm/model assumptions, not human behavior. The actual external C++ threshold-cascade simulator source was not available in this cycle; the existing built-in v0.4.2 ABM was extended instead. Do not claim integration with the external research repository. To integrate it, specify exact fixed parameters, deterministic index seeds, graph generation, scalar reference and result bounds, review and version the kernel in source, then repeat cross-platform tests; never submit executable code remotely.

## Reproduce on a private cluster

```sh
python examples/research_program.py --config ../dc-private/coordinator --size 50000 --chunk 10000 --out research.json
```

Full recomputation per accepted part on a trusted machine; export job, task rows, per-node contributions, verification times and deterministic scenario outcomes. For lab only:

```sh
python examples/final_smoke.py --size 20000 --out local-research.json
```

Do not add incompatible units together. Record job type, size, kernel version, backend, input assumptions and topology. Use real empirical datasets only after consent, data protection and methodological review. Current fixed kernels also support numerical midpoint quadrature, prime counting and exact integer Monte Carlo pi. Add new fixed audited kernels only when a research need exists.
