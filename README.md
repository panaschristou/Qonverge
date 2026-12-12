![Qonverge QEC • Quantum and HPC, engineered as one.](assets/qonverge.svg)

<p align="center">
  <a href="#compare"><strong>Compare upgrades</strong></a> ·
  <a href="#start"><strong>Quickstart</strong></a> ·
  <a href="#research"><strong>Research</strong></a>
</p>

# Qonverge QEC

**Qonverge develops the infrastructure engineering platform for fault-tolerant quantum computing (FTQC).** Our mission is to enable quantum processors and high-performance computing (HPC) infrastructure to operate as a tightly integrated system.

Our first product, **Qonverge QEC**, enables hardware architects, HPC centers and quantum computing developers to design and provision the classical infrastructure required for real-time quantum error correction (QEC).

Qonverge brings quantum execution, classical computation, communication, decoding and feedback into a unified system-level model. Engineers can explore candidate architectures, identify performance bottlenecks and determine which hardware configurations meet their workloads’ performance requirements before deployment.

## ⚛️ Quantum error correction at the core

Fault-tolerant quantum computing depends on continuous coordination between quantum processors and classical computing infrastructure. Every round of quantum error correction generates measurements that must be transferred, decoded and returned to the quantum controller in time to support computation.

As quantum systems scale, the performance of this classical infrastructure becomes increasingly important. Insufficient decoding capacity, communication bandwidth or buffering can delay quantum execution and increase the amount of error correction required to complete an application.

Qonverge QEC enables engineers to explore these dependencies together and determine how to provision the complete system for real-time error correction.

<a name="compare"></a>

## ⚡ Which upgrade pays off?

In a [simulation with 32 concurrent jobs](https://arxiv.org/html/2607.13351v2), expanding the decoder pool from 2 to 16 slots made **no difference**. Pairing that upgrade with an increase in link bandwidth from 1 to 8 GB/s cut runtime by **76%**.

![Simulated runtime in milliseconds. Baseline 1,932.5. Eight times the decoder capacity alone 1,932.5. Eight times the bandwidth alone 1,891.9. Both upgrades 463.7.](assets/upgrades.svg)

The link kept the extra decoders waiting for data. Widening the link alone moved the queue to the decoders and cut runtime by just **2.1%**. With both upgrades, the same workload finished **4.17× faster**.

> **Size the link and decoder pool together.** Check whether earlier feedback lets the next quantum operation start sooner.

## 🏗️ Platform capabilities

| Capability | Available functionality |
| --- | --- |
| [**Quantum–classical architecture modeling**](src/hybridqc/hcu/topology.py) | Configurable quantum processing units (QPUs), CPUs, GPUs, controllers and communication links. |
| [**Streaming quantum error correction**](extensions/hcu_native_rust/crates/hcu_native_core/src/engine_v2/qec/process.rs) | Measurement generation, syndrome transfer, decoder execution, feedback delivery and application progress. |
| [**QEC code modeling**](src/hybridqc/subroutines/qec/codes.py) | Six configurable code models covering rotated and unrotated surface codes, toric codes, color codes and two quantum LDPC configurations. |
| [**Decoder performance modeling**](src/hybridqc/subroutines/qec/profiles.py) | 22 configurable decoder timing profiles spanning matching, union-find, belief propagation, neural and streaming approaches. |
| [**Resource provisioning**](examples/provisioning.py) | Exploration of decoding capacity, communication bandwidth, buffer capacity and controller resources. |
| [**Concurrent workload execution**](examples/concurrency.py) | Multiple applications competing for shared computational and communication resources. |
| [**Performance analysis**](extensions/hcu_native_rust/crates/hcu_native_core/src/engine_v2/accounting/trace.rs) | Application completion times, resource contention, queueing delays and execution traces. |
| [**Native execution engine**](extensions/hcu_native_rust/crates/hcu_native_core/src/engine_v2/runtime/executor.rs) | [Python configuration interfaces](src/hybridqc/native/runtime/preparation.py) backed by a Rust execution engine. |

## 🧭 Built for Quantum–HPC Infrastructure

A faster decoder can only help once it receives the measurements. Qonverge follows each round from readout through decoding to the controller that applies the feedback. Hold the workload fixed and change the machine to see which upgrade brings the application closer to its runtime target.

| Engineering question | What you can test | Run the example |
| --- | --- | --- |
| **Where does feedback stall?** | Follow four jobs through a shared decoder pool and count completed rounds. | [QEC feedback](examples/quickstart.py) |
| **Which capacity should grow first?** | Change decoder capacity and link bandwidth independently, then together. | [Joint provisioning](examples/provisioning.py) |
| **How much buffering is enough?** | Vary the number of outstanding rounds and compare transfer waits. | [Buffer depth](examples/buffering.py) |
| **How many jobs can share the machine?** | Compare mean and last completion times as concurrent demand grows. | [Concurrency](examples/concurrency.py) |

## 📡 Hardware intelligence

Qonverge combines configurable architecture models with a proprietary collection of hardware measurements, communication characteristics and performance profiles.

This combination enables architecture studies informed by real hardware behavior and supports the evaluation of emerging quantum–classical infrastructure. As hardware platforms evolve, Qonverge can incorporate new measurements and evaluate their impact on application performance.

The software supports independent studies using user-supplied hardware parameters. Qonverge maintains its proprietary measurement datasets and calibrated performance profiles separately.

<a name="start"></a>

## 🚀 Quickstart

macOS or Linux · Python 3.10+ · Rust with Cargo

Run a self-contained provisioning study using synthetic inputs. Four jobs each issue 32 rounds of error correction. The example checks that all 128 decodes finish in every configuration. The published 32-job comparison above uses a separate workload.

<details>
<summary><strong>1. Install from the source checkout</strong></summary>

Run these commands from the repository root.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt maturin
python -m pip install -e .
python -m maturin develop --release \
  --manifest-path extensions/hcu_native_rust/crates/hcu_native_py/Cargo.toml
```

</details>

**2. Run the comparison**

```sh
python examples/provisioning.py
```

**3. Read the result**

| Decoder slots | Link bandwidth | Last job finishes | Total decoder wait |
| ---: | ---: | ---: | ---: |
| 1 | 1 GB/s | 517.802 µs | 1,489.240 µs |
| 4 | 1 GB/s | 274.150 µs | 530.240 µs |
| 1 | 8 GB/s | 513.994 µs | 1,502.680 µs |
| 4 | 8 GB/s | **134.698 µs** | **8.272 µs** |

With one decoder slot, a faster link moves work into the decoder queue sooner. The last job finishes only 3.808 µs earlier. With four slots, the same link upgrade saves 139.452 µs. The wait column sums delays across all decoder requests, so overlapping waits can exceed elapsed time.

To try your own timings, adjust the inputs in [quickstart.py](examples/quickstart.py). The reference values in [provisioning.py](examples/provisioning.py) apply to the supplied synthetic workload.

## ✅ Engineering and validation

Qonverge QEC is developed with automated verification across its Python interfaces and native Rust execution engine. The verification suite covers resource scheduling, QEC feedback, [decoder timing](tests/native/test_native_runtime_parity.py), buffer management, [concurrent execution](tests/native/test_native_v2_parallel_determinism.py) and [deterministic observation](tests/native/test_native_observation.py).

The repository includes [executable architecture studies](examples/provisioning.py) and [automated tests](.github/workflows/ci.yml) that allow engineers to independently inspect and evaluate the platform.

<a name="research"></a>

## 🔬 Research foundations

[**HybridQC**](https://arxiv.org/abs/2607.13352) models how quantum processors, classical processors, controllers, and links share resources. [**TandemQEC**](https://arxiv.org/abs/2607.13351v2), originally called StreamingQEC, follows each round of error correction through that machine until the controller can act on the result.

<details>
<summary><strong>Implementation</strong></summary>

Python prepares experiments through the `hybridqc` package. The Rust engine advances simulated time and schedules work on shared resources.

</details>

## 🔭 From architecture exploration to integrated quantum–HPC systems

Qonverge is building toward a unified engineering platform that connects the design, provisioning and operation of quantum–classical computing infrastructure.

| Product | Status | Objective |
| --- | --- | --- |
| **Qonverge QEC** | Implemented | Design and provision infrastructure for real-time quantum error correction. |
| **Qonverge Resource Estimation** | Planned | Translate application requirements into quantum, classical and communication resource requirements. |
| **Qonverge System Management** | Planned | Coordinate workloads and manage resources across integrated quantum–classical systems. |

Our development roadmap includes broader hardware characterization, magic-state factory modeling, workload-aware resource management and coordinated execution across quantum and classical resources.

**Our long-term vision is to deliver tightly integrated quantum–HPC systems that combine hardware from multiple vendors with Qonverge’s infrastructure engineering and system management software.**
