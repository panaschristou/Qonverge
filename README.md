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

We validated our processor timing models against experiments on three IBM Quantum systems (Fez, Kingston and Marrakesh) and two D-Wave machines (Advantage 1 and Advantage 2). [HybridQC](https://arxiv.org/abs/2607.13352) reports those measurements. In a separate study, we tested our models of the classical error correction pipeline across 960 CPU and GPU runs. [TandemQEC](https://arxiv.org/abs/2607.13351v2) reports a median absolute relative error of 1.06% for median pipeline latency. We use these timing models to simulate how design choices affect application runtime.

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

Teams start by testing an error correction design. They can then use the same component models to estimate the resources an application needs and, ultimately, schedule jobs on the deployed system.

| Product | Platform availability | Decision it supports |
| --- | --- | --- |
| Qonverge QEC | Available through pilots | Which combination of decoder capacity and link bandwidth lets the quantum processor keep working? |
| Qonverge Capacity | Preview | What quantum and classical resources does an application need to meet its runtime target? |
| Qonverge Runtime | In development | Which jobs can run together while meeting their feedback deadlines? |

This repository contains the Qonverge QEC engine. Qonverge Capacity and Qonverge Runtime are part of our broader platform development.

### 🚀 Development plan

Qonverge is building an integrated platform for designing, provisioning and operating fault-tolerant quantum computing systems. Over the next 36 months, we plan to expand our existing engineering capabilities into a commercial platform connecting quantum hardware, classical infrastructure and system software.

**Available today · Qonverge Engine and QEC pilots**

Engineers can evaluate quantum–classical architectures, compare hardware configurations and identify communication and decoding bottlenecks. Qonverge QEC is available through team-led pilots, alongside eight interactive demonstrations.

**Next 6 months · Self-service Qonverge Cloud**

Enable engineering teams to configure architectures, run QEC and capacity studies, compare competing designs and export reproducible results through private cloud workspaces.

**6–12 months · Vendor Integration Platform**

Provide hardware and software vendors with reusable integration interfaces, component profiles and validation tools. We aim to onboard two to three design partners and demonstrate our first multi-vendor reference architecture.

**12–24 months · Enterprise FTQC Engineering Platform**

Expand into full-system capacity planning, architecture optimization and continuous validation against partner testbeds. Support private-cloud and on-premises deployments, with scheduling recommendations evaluated against operational workloads.

**24–36 months · Integrated FTQC Systems Platform**

Bring together partner quantum processors, controllers, decoders, accelerators and classical infrastructure through Qonverge software. Enable deployable reference architectures, application-level provisioning and runtime coordination across multiple quantum processors and shared computing resources.

[Explore our full development roadmap →](https://qonverge.tech/roadmap/)

Future extensions to this public repository will include modeling of magic-state production, storage and their impact on application performance.

We plan to commercialize Qonverge through enterprise software licensing, vendor integrations and engineering services. Partner pilots will use measured hardware and software performance to evaluate architectures, guide infrastructure investments and prepare integrated systems for deployment.

**Where we want to collaborate**

We welcome teams that can supply measurements or host a reference system. We would like to work with AMD, Intel and NVIDIA on processor and accelerator timing, IBM Quantum, Google Quantum AI, IonQ and Quantinuum on quantum hardware profiles, and Quantum Machines, Qblox and Riverlane on control and decoding. For example, a pilot could combine measured AMD CPU performance with IonQ trapped-ion timing to estimate the classical capacity needed for a target workload. These are prospective collaborations.

**Our long-term vision is to deliver tightly integrated quantum–HPC systems that combine hardware from multiple vendors with Qonverge’s infrastructure engineering and system management software.**
