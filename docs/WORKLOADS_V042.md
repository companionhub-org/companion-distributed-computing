# Allowlisted workloads v0.4.2

| Kernel | Input N | Output | Purpose |
|---|---|---|---|
| `stockout` | synthetic 30-day periods | fraction with total demand >300 | historical baseline |
| `stockout_buffer` | same periods | fraction with total demand >330 | compare reserve policy using common random numbers |
| `diffusion` | independent 32-agent trials | mean fraction active after cascade | exploratory threshold ABM |
| `diffusion_strict` | same trials | mean fraction active under stricter rule | paired sensitivity analysis |
| `montecarlo` | points | estimate of π | CPU sampling |
| `integral` | midpoint bins | integral 4/(1+x²) over [0,1] | numerical method |
| `primes` | integer upper bound | count below N | CPU-bound reference |

Inventory: 30 days, each demand 5..15 integer, deterministic index-derived Mix64 pseudorandom generator; no replenishment, no calibration, no empirical risk forecast. Same trial indices across capacity scenarios enable a paired comparison. Repeated indices are repeat computations, not new unique observations. For diffusion, 32 agents on a ring with neighbors ±1, ±2. Initial active mask is bitwise AND of two 64-bit mixed seeds truncated to 32 bits (approx 25% activation probability). Synchronous updates, irreversible adoption if at least 2 (strict: 3) neighbors active, stop at fixed point or 12 updates. The returned integer per part is the sum of active agents; coordinator divides by 32*N. Exact integer per-part and partition invariance checked; tests compare bitset implementation to independent list-of-bools model for 100 indices per threshold. No inference about real behavior or LLM agents. Do not present either as a completed study of human information diffusion.

`python examples/research_demo.py --config ../dc-private/coordinator --size 50000 --chunk 5000 --out evidence/demo.json` runs four paired scenarios, independently recomputes all parts, reports differences. This is a synthetic demonstration and can be a future computational baseline for Companion Lab Information Diffusion, not integration with its existing repository/model/data. To integrate an actual ABM, freeze the research specification, add a bounded named kernel in reviewed source, verify against a standalone reference, release all peers together. No user-uploaded scripts, dynamic imports or arbitrary payload execution. Future optimization/numerical parameter sweeps require explicit bounded, versioned inputs and testable outputs; not implemented as a general parameter engine.
