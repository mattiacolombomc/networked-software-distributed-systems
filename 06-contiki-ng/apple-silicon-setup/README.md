# NSDS Contiki-NG fork on Apple Silicon Macs

Mattia Colombo, NSDS 2026-27. Last update: 21 December 2026.

This folder contains what I used to run the course fork of Contiki-NG and COOJA on a Mac with an Apple Silicon processor, for the labs and for the evaluation of 21 December.

| File | What it is |
|---|---|
| `contikiVM-patch/contiki-ng-cooja-64bit.patch` | change to the fork, 3 files in `arch/platform/cooja` |
| `contikiVM-patch/cooja-64bit.patch` | change to the COOJA submodule, 5 files in `tools/cooja` |
| `contikiVM-setup.sh` | script that builds the whole environment inside an arm64 Linux VM |

## 1. The problem

The course VM is Ubuntu 16.04 for 32-bit x86. An Apple Silicon Mac virtualizes only arm64 guests, so that image can only run under full emulation, which is too slow for COOJA.

The COOJA of the fork (submodule at commit `a5904b98`, June 2018) runs COOJA motes only on a 32-bit JVM. So a plain arm64 Linux VM is not enough either.

## 2. The approach

1. An Ubuntu 24.04 **arm64** VM with **Rosetta for Linux** enabled. Rosetta translates x86_64 Linux binaries at near native speed. It does not translate 32-bit binaries.
2. Inside the VM, an Ubuntu 16.04 **x86_64** userland in a chroot (`schroot`), executed by Rosetta, with OpenJDK 8 (64 bit), ant, gcc 5.4 and msp430-gcc 4.7.2 (the compiler of `tools/docker/Dockerfile`). COOJA and the builds for the `cooja` and `sky` targets run there.
3. `make TARGET=native` runs directly in the arm64 VM.
4. Two patches make COOJA motes work on a 64-bit JVM.

## 3. What the patches change

Application code (`examples/`, `os/`) is not touched. The patches apply to the `develop` branch at commit `923234b7b`.

With a 64-bit JVM and the fork as it is, I saw two failures.

**Failure 1.** The simulation stops with `MoteMemoryException: Getting memory segment ... failed`. COOJA handles mote memory addresses as 32-bit integers. The upstream project fixed this in 2022 (`contiki-ng/cooja`). `cooja-64bit.patch` brings those changes into the submodule: 44 lines changed in `CoreComm.java`, `ContikiMoteType.java`, `ConfigurationWizard.java`, `corecomm_template.java` and `test_template.c`. On the C side, three JNI signatures in `arch/platform/cooja/platform.c` go from `jint` to `jlong`.

**Failure 2.** The JVM crashes inside `libjvm`. The context switch of COOJA motes (`arch/platform/cooja/sys/cooja_mtarch.c`) is hand-written for 32-bit x86. In a 64-bit build it does not preserve registers r12 to r15, which the JVM uses. The patch adds a second implementation based on `getcontext`, `makecontext` and `swapcontext`, selected with `#if defined(__x86_64__)`. The 32-bit code path is unchanged. The stack is still inside the thread structure, so it is saved and restored with the mote memory as before.

## 4. Applying the patches by hand

```bash
P=/full/path/to/contikiVM-patch
cd nsds-contiki-ng
git apply $P/contiki-ng-cooja-64bit.patch
git -C tools/cooja apply $P/cooja-64bit.patch
cd tools/cooja && ant jar
```

`ant jar` has to run where Java 8 and ant are. In the environment of section 5 that is `x86 ant jar`.

To remove them, the same two `git apply` commands with `-R`.

Mote types compiled before the patch must be rebuilt: in COOJA press Clean before Compile.

## 5. Building the whole environment with the script

Requirements: an Ubuntu 24.04 arm64 VM with a desktop, Rosetta for Linux enabled and registered in the guest (the script checks `/proc/sys/fs/binfmt_misc/rosetta` and prints a warning if it is missing), internet access.

Copy the script and the `contikiVM-patch` folder into the VM, then:

```bash
sudo bash contikiVM-setup.sh
```

It takes about 20 minutes and can be run again: finished steps are skipped. It creates:

- `/srv/contiki-x86`: the x86_64 userland run by Rosetta. This is the one to use.
- `/srv/contiki-i386`: an i386 userland run by `qemu-user`. It is only a fallback and the source of the MSP430 compiler (see section 7).
- `~/nsds-contiki-ng`: the fork with submodules, patched, with COOJA built.
- mosquitto on port 1883 (IPv4 and IPv6). The bridge to `mqtt.neslab.it:3200` is in `/etc/mosquitto/conf.d/contiki.conf`, commented out.
- the commands below.

| Command | What it does |
|---|---|
| `cooja [file.csc]` | starts COOJA with its window. Same as `ant run` in `tools/cooja` |
| `x86 make TARGET=sky` | runs a command in the x86_64 userland. `x86` alone opens a shell there |
| `cooja-build` | rebuilds COOJA (`ant jar`) |
| `contiki-patch64` | applies the patches again, `contiki-patch64 -R` removes them |
| `contiki-stop` | closes COOJA and a `tunslip6` left running |

Two things to know when using it:

- Java 8 does not scale on Retina displays. The VM display must be set to scale 1x (I use 1600x1000), otherwise COOJA is unreadable.
- When a `.csc` is opened from the command line, COOJA shows "Create Mote Type" for each COOJA mote type: Compile, wait, then Create. With File, Open simulation the build starts by itself.

## 6. What I tested

All of this on one machine: Apple Silicon Mac, VMPal as hypervisor, Ubuntu 24.04 arm64 guest with 6 cores and 8 GB.

| Test | Result |
|---|---|
| `make TARGET=native` on `hello-world` | works, 2.3 s |
| COOJA window, `rpl-udp-cooja.csc` (COOJA motes) and `rpl-udp-sky.csc` (Sky motes) | works. 8 Sky motes run at about 66 times real time |
| `mqtt-demo/debug.csc` with the border router, `connect-router-cooja`, mosquitto on `fd00::1` | works. Nodes connect, `mosquitto_sub` receives the messages |
| 18 simulations in a row without the window (12 Sky, 6 RPL) | all "TEST OK" |
| labs and the evaluation of 21 December (COOJA motes, RPL, UDP) | done in this environment |
| the two patches against the fork | identical to the diff of the working tree. On a clean copy at commits `923234b7b` and `a5904b98` both apply with the commands of section 4 |

## 7. What I did not test, and limits

- **The script from start to end on an empty VM.** It reproduces the commands I ran by hand, in order. I did not run it as a whole on a fresh VM.
- **Other hypervisors.** Rosetta for Linux is a feature of Apple's Virtualization framework. UTM (free) offers it with "Use Apple Virtualization" and "Enable Rosetta". Parallels offers it too. I did not try them. In those the guest has to mount the Rosetta share and register it with `update-binfmts`, as Apple describes in "Running Intel Binaries in Linux VMs".
- **VirtualBox on Apple Silicon.** From version 7.1 it runs arm64 Linux guests on these Macs. As far as I could find, it does not provide Rosetta, so the x86_64 userland would have to run under `qemu-user`. I did not try this. What I did try is the i386 userland under `qemu-user`, which needs no patch: all tests passed, but the JVM hung at random (1 start in 5, and once in the middle of a simulation). For this reason I do not recommend that path.
- **A real x86_64 machine.** The patches were tested only on x86_64 code translated by Rosetta. I did not try them on an Intel computer with a 64-bit Linux.
- **Real hardware over USB.** Not tried. The ARM toolchain of the Dockerfile is not installed.
- **The bridge to the public broker.** Prepared but not tried.
- **The download checks.** The script verifies the SHA-256 of the two Ubuntu base archives (values from the SHA256SUMS file of the Ubuntu site) and of the MSP430 compiler archive before extracting them. The compiler site publishes no checksum, so that value is the one of the file as downloaded on 22 December 2026. I tested the check on the Ubuntu archive with the right value and with a wrong one. I did not rerun the script with it inside the VM.
- **The MQTT broker is open.** As in the course VM, Mosquitto listens on port 1883 on every interface and accepts clients without a password, because the simulated nodes reach it through the tunnel interface that exists only while the border router runs. This is meant for a lab VM behind the NAT of the hypervisor. Do not expose the VM to a network you do not control.

The patches change the simulator, so results obtained with them come from a simulator that differs from the one in the course VM. I saw no difference in the behaviour of the examples.

## 8. Giving students a ready image

The script builds the environment in an existing VM. A ready image, like the `.ova` of the course, would be the export of a prepared VM from the chosen hypervisor (for UTM, a `.utm` bundle). I do not have one to share: my VM is in the format of VMPal and has my own files in it.
