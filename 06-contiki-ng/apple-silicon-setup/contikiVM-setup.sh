#!/bin/bash
# Ricostruisce da zero l'ambiente Contiki-NG del corso NSDS dentro una VM
# Ubuntu 24.04 arm64 di VMPal con Rosetta attiva (VM "Contiki NSDS").
#
# Va eseguito DENTRO la VM, come root, con la cartella contikiVM-patch accanto allo script:
#     sudo bash contikiVM-setup.sh
# (dal Mac: copia nella VM questo file e la cartella contikiVM-patch, per esempio passando
#  dalla cartella Downloads condivisa, che nella VM e' /media/VMPal/Downloads)
# Tempo: circa 20 minuti (quasi tutto e' l'installazione dei pacchetti i386 sotto emulazione).
# Si puo' rilanciare: i passi gia' fatti vengono saltati.
#
# Cosa crea:
#   /srv/contiki-x86    Ubuntu 16.04 x86_64 eseguito con Rosetta  -> AMBIENTE PRINCIPALE:
#                       COOJA, COOJA mote, Sky mote (Java 8 a 64 bit, gcc 5.4, msp430-gcc 4.7.2)
#   /srv/contiki-i386   Ubuntu 16.04 i386 eseguito con qemu-user   -> RISERVA (come la VM del docente,
#                       ma la JVM emulata ogni tanto si blocca) e sorgente del compilatore MSP430
#   comandi: x86, x32, cooja, cooja32, cooja-build, contiki-patch64, contiki-stop
#   ~/nsds-contiki-ng   il fork del corso, con la correzione a 64 bit applicata e COOJA compilato
#   mosquitto in ascolto su tutte le interfacce (IPv4 e IPv6), porta 1883
#
# Perche' due ambienti e una correzione: il COOJA del fork (giugno 2018) fa funzionare i COOJA mote
# solo con JVM a 32 bit. Rosetta traduce solo x86 a 64 bit. La correzione (contikiVM-patch/) porta
# nel fork il supporto a 64 bit: 5 file di tools/cooja presi dalle modifiche fatte a monte nel 2022
# e 3 file di arch/platform/cooja. Il codice applicativo (examples/, os/) non viene toccato.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
U="${SUDO_USER:?Lanciami con sudo da un utente normale: sudo bash contikiVM-setup.sh}"   # utente della VM
H="$(getent passwd "$U" | cut -d: -f6)"
UID_N="$(id -u "$U")"
I386=/srv/contiki-i386
X86=/srv/contiki-x86
SHARE=/usr/local/share/contiki
BASE=https://cdimage.ubuntu.com/ubuntu-base/releases/16.04/release
# SHA-256 degli archivi scaricati. Ogni archivio viene controllato prima di essere estratto:
# se la somma non torna lo script si ferma.
# Ubuntu base: valori del file SHA256SUMS pubblicato nella stessa cartella.
SUM_BASE_I386=63212a6c552a8eb824a2d46d7f993ef4d52ebd25ee193a1d337ac54cd298c8f8
SUM_BASE_AMD64=9c160b522568c0c3f2c396cfe7c966f1a63aa1a5e9f6f966a74fdf3571ad49a0
# Compilatore MSP430: il sito non pubblica una somma, questo e' il valore del file del 22/12/2026.
SUM_MSPGCC=1cad781aa223552ef33855bfdc3d33f36c98b5e2db68068f5c9ac8bd5fcba08c
export DEBIAN_FRONTEND=noninteractive

[ "$(id -u)" = 0 ] || { echo "Eseguimi con sudo"; exit 1; }
[ "$(uname -m)" = aarch64 ] || { echo "Pensato per una VM arm64"; exit 1; }
mkdir -p "$SHARE"
if [ -f "$HERE/contikiVM-patch/cooja-64bit.patch" ]; then cp "$HERE"/contikiVM-patch/*.patch "$SHARE/"; fi
[ -f "$SHARE/cooja-64bit.patch" ] && [ -f "$SHARE/contiki-ng-cooja-64bit.patch" ] \
  || { echo "Mancano le patch: metti la cartella contikiVM-patch accanto a questo script"; exit 1; }

echo "== 1. Pacchetti della VM (arm64, nativi)"
apt-get update -q
apt-get install -y -q git build-essential schroot qemu-user-static binfmt-support \
  mosquitto mosquitto-clients openssh-server curl wget net-tools
# Rosetta (registrata da VMPal) deve restare l'unico interprete degli x86_64: il qemu-x86_64 che arriva
# con qemu-user-static va tolto. systemd lo riattiverebbe a ogni avvio: lo si maschera e lo si toglie subito.
ln -sf /dev/null /etc/binfmt.d/qemu-x86_64.conf
if [ -e /proc/sys/fs/binfmt_misc/qemu-x86_64 ]; then echo -1 > /proc/sys/fs/binfmt_misc/qemu-x86_64; fi
grep -q rosetta /proc/sys/fs/binfmt_misc/rosetta 2>/dev/null \
  || echo "ATTENZIONE: Rosetta non risulta attiva (impostazione 'rosetta' della VM in VMPal): l'ambiente x86_64 non partira'."

echo "== 2. sudo senza password nella VM (serve a tunslip6 / connect-router-cooja)"
echo "$U ALL=(ALL) NOPASSWD: ALL" > /etc/sudoers.d/90-contiki
chmod 440 /etc/sudoers.d/90-contiki

echo "== 3. mosquitto come nella VM del corso"
cat > /etc/mosquitto/conf.d/contiki.conf <<'EOF'
# Ascolta su tutte le interfacce (IPv4 e IPv6), senza autenticazione
listener 1883
allow_anonymous true
# Per inoltrare anche al broker pubblico del corso, togli il commento alle 4 righe sotto
# e poi: sudo systemctl restart mosquitto
#connection bridge-01
#address mqtt.neslab.it:3200
#topic # out 0
#topic # in 0
EOF
systemctl enable -q mosquitto
systemctl restart mosquitto

# Monta proc/dev/sys in una radice, esegue un comando in chroot, smonta.
in_root() {
  local R="$1"; shift
  mount -t proc proc "$R/proc"; mount --rbind /dev "$R/dev"; mount --make-rslave "$R/dev"; mount -t sysfs sys "$R/sys"
  local rc=0; chroot "$R" /bin/sh -c "$*" || rc=$?
  umount -R "$R/dev"; umount "$R/sys"; umount "$R/proc"
  return $rc
}
# Scarica ubuntu-base 16.04 e prepara una radice. Nota: debootstrap qui NON funziona,
# perche' monta /proc dall'interno e sia Rosetta sia qemu vogliono /proc gia' montato.
make_root() {
  local R="$1" ARCH="$2" SUM="$3" TGZ
  [ -x "$R/bin/sh" ] && return 0
  mkdir -p "$R"
  TGZ=$(mktemp /tmp/ubuntu-base.XXXXXX)
  wget -q -O "$TGZ" "$BASE/ubuntu-base-16.04.6-base-$ARCH.tar.gz"
  echo "$SUM  $TGZ" | sha256sum -c --quiet -
  tar xzf "$TGZ" -C "$R"; rm -f "$TGZ"
  cp /etc/resolv.conf "$R/etc/resolv.conf"
  printf '#!/bin/sh\nexit 101\n' > "$R/usr/sbin/policy-rc.d"; chmod +x "$R/usr/sbin/policy-rc.d"
  mkdir -p "$R/dev/shm"
}
PKGS="build-essential git wget unzip default-jdk ant srecord rlwrap gdb mosquitto-clients sudo \
iproute2 iputils-ping net-tools ca-certificates libxext6 libxrender1 libxtst6 libxi6 fontconfig \
fonts-dejavu python-serial nano less bzip2 time"

echo "== 4. Ambiente i386 (qemu-user): riserva, e sorgente del compilatore MSP430"
make_root "$I386" i386 "$SUM_BASE_I386"
if [ ! -x "$I386/usr/bin/ant" ]; then
  in_root "$I386" "export DEBIAN_FRONTEND=noninteractive; apt-get update -q && apt-get install -y -q --no-install-recommends $PKGS"
fi
if [ ! -x "$I386/usr/local/bin/msp430-gcc" ]; then
  # Stesso compilatore MSP430 del Dockerfile del fork (tools/docker/Dockerfile). Sono binari i386.
  in_root "$I386" "cd /tmp && wget -q http://simonduq.github.io/resources/mspgcc-4.7.2-compiled.tar.bz2 && echo '$SUM_MSPGCC  mspgcc-4.7.2-compiled.tar.bz2' | sha256sum -c --quiet - && tar xjf mspgcc-4.7.2-compiled.tar.bz2 -C /tmp && cp -f -r /tmp/msp430/* /usr/local/ && rm -rf /tmp/msp430 /tmp/mspgcc*"
fi
echo "$U ALL=(ALL) NOPASSWD: ALL" > "$I386/etc/sudoers.d/$U"; chmod 440 "$I386/etc/sudoers.d/$U"
grep -q '(i386)' "$I386/etc/bash.bashrc" || echo 'PS1="(i386) $PS1"' >> "$I386/etc/bash.bashrc"

echo "== 5. Ambiente x86_64 (Rosetta): quello principale"
make_root "$X86" amd64 "$SUM_BASE_AMD64"
if [ ! -x "$X86/usr/bin/ant" ]; then
  in_root "$X86" "export DEBIAN_FRONTEND=noninteractive; apt-get update -q && apt-get install -y -q --no-install-recommends $PKGS"
fi
if [ ! -e "$X86/lib/ld-linux.so.2" ]; then
  # Librerie i386 minime: servono a msp430-gcc 4.7.2, che e' i386 e viene eseguito da qemu-user.
  in_root "$X86" "export DEBIAN_FRONTEND=noninteractive; dpkg --add-architecture i386; apt-get update -q; apt-get install -y -q --no-install-recommends libc6:i386 zlib1g:i386"
fi
[ -x "$X86/usr/local/bin/msp430-gcc" ] || cp -a "$I386/usr/local/." "$X86/usr/local/"
echo "$U ALL=(ALL) NOPASSWD: ALL" > "$X86/etc/sudoers.d/$U"; chmod 440 "$X86/etc/sudoers.d/$U"
grep -q '(x86)' "$X86/etc/bash.bashrc" || echo 'PS1="(x86) $PS1"' >> "$X86/etc/bash.bashrc"

# Solo nell'ambiente i386 (fatto DOPO la copia di /usr/local qui sopra): la JVM x86 sotto qemu-user
# ogni tanto si blocca all'avvio (misurato: 1 avvio su 5) se i suoi thread girano su piu' core.
# `java` diventa un involucro che la lega a un solo core (8 avvii su 8 riusciti); make e i compilatori
# tornano a usare tutti i core. Non basta a renderla affidabile: un blocco a simulazione in corso
# si e' visto anche cosi'. Per questo l'ambiente principale e' quello con Rosetta.
cat > "$I386/usr/local/bin/java" <<'EOF'
#!/bin/sh
N=$(grep -c ^processor /proc/cpuinfo 2>/dev/null); [ "$N" -gt 0 ] 2>/dev/null || N=1
C=$(( $$ % N ))
exec taskset -c "$C" /usr/bin/java "$@"
EOF
cat > "$I386/usr/local/bin/make" <<'EOF'
#!/bin/sh
exec taskset 0xffff /usr/bin/make "$@"
EOF
chmod +x "$I386/usr/local/bin/java" "$I386/usr/local/bin/make"

echo "== 6. schroot: entrare negli ambienti da utente normale, con home e /tmp condivisi"
rm -rf /etc/schroot/contiki; cp -r /etc/schroot/desktop /etc/schroot/contiki
sed -i '/var\/lib\/dbus/d' /etc/schroot/contiki/fstab
echo '/dev/shm        /dev/shm        none    rw,bind         0       0' >> /etc/schroot/contiki/fstab
for pair in "contiki:$X86:Ubuntu 16.04 x86_64 (Rosetta)" "contiki32:$I386:Ubuntu 16.04 i386 (qemu-user), come la VM del corso"; do
  IFS=: read -r name dir desc <<<"$pair"
  cat > "/etc/schroot/chroot.d/$name.conf" <<EOF
[$name]
description=$desc
type=directory
directory=$dir
users=$U
root-users=$U
profile=contiki
preserve-environment=true
EOF
done

echo "== 7. Comandi"
# Parte comune a x86 e x32: la chiave di accesso allo schermo sta in /run/user, che dentro
# l'ambiente non c'e'; se ne usa una copia in /tmp (che e' condivisa).
XAUTH_SNIPPET='if [ -n "$XAUTHORITY" ] && [ -r "$XAUTHORITY" ]; then
  install -m 600 "$XAUTHORITY" "/tmp/.contiki-xauth-$UID" 2>/dev/null && export XAUTHORITY="/tmp/.contiki-xauth-$UID"
fi'
cat > /usr/local/bin/x86 <<EOF
#!/bin/bash
# Entra nell'ambiente Ubuntu 16.04 x86_64 (tradotto da Rosetta) nella cartella corrente.
# Qui girano COOJA, i COOJA mote e gli Sky mote (con la correzione a 64 bit: contiki-patch64).
# Uso: x86            -> shell interattiva (prompt "(x86)", exit per uscire)
#      x86 comando... -> esegue un comando
export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
$XAUTH_SNIPPET
if [ \$# -eq 0 ]; then exec schroot -c contiki -- bash; else exec schroot -c contiki -- "\$@"; fi
EOF
cat > /usr/local/bin/x32 <<EOF
#!/bin/bash
# RISERVA: entra nell'ambiente Ubuntu 16.04 i386 (emulato con qemu-user) nella cartella corrente.
# Uso: x32            -> shell interattiva (prompt "(i386)")
#      x32 comando... -> esegue un comando
export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-i386
$XAUTH_SNIPPET
if [ \$# -eq 0 ]; then exec schroot -c contiki32 -- bash; else exec schroot -c contiki32 -- "\$@"; fi
EOF
cat > /usr/local/bin/contiki-patch64 <<'EOF'
#!/bin/bash
# Applica al fork del corso la correzione che fa funzionare i COOJA mote a 64 bit (serve per Rosetta).
# Tocca solo il simulatore e lo strato di piattaforma "cooja": tools/cooja (5 file Java/config) e
# arch/platform/cooja (platform.c, sys/cooja_mtarch.c, sys/cooja_mtarch.h). Il codice applicativo non cambia.
# Si puo' rilanciare: se la correzione c'e' gia' non fa nulla. Va rilanciato dopo un git checkout/pull
# che riporti quei file alla versione originale.   Per toglierla: contiki-patch64 -R
C="${CONTIKI_NG:-$HOME/nsds-contiki-ng}"; P=/usr/local/share/contiki; R="$1"
one() { # cartella patch
  if [ "$R" = "-R" ]; then
    git -C "$1" apply -R --check "$2" 2>/dev/null && git -C "$1" apply -R "$2" && echo "tolta: $2" || echo "non presente: $2"
  elif git -C "$1" apply -R --check "$2" 2>/dev/null; then echo "gia' applicata: $2"
  elif git -C "$1" apply --check "$2"; then git -C "$1" apply "$2" && echo "applicata: $2"
  else echo "NON applicabile (file diversi dal previsto): $2"; return 1; fi
}
one "$C" "$P/contiki-ng-cooja-64bit.patch" && one "$C/tools/cooja" "$P/cooja-64bit.patch" || exit 1
echo "Ora ricompila COOJA con: cooja-build   (e ricompila i nodi: in COOJA premi Clean prima di Compile)"
EOF
cat > /usr/local/bin/cooja <<'EOF'
#!/bin/bash
# Avvia COOJA (interfaccia grafica) dal fork del corso, nell'ambiente x86_64 tradotto da Rosetta.
# Equivale a `ant run` in tools/cooja.   Uso: cooja [file.csc]
# Richiede la correzione a 64 bit (contiki-patch64) e COOJA compilato (cooja-build): se mancano li fa.
C="${CONTIKI_NG:-$HOME/nsds-contiki-ng}"
if ! grep -q COOJA_MTARCH_UCONTEXT "$C/arch/platform/cooja/sys/cooja_mtarch.h" 2>/dev/null; then
  contiki-patch64 || exit 1; rm -f "$C/tools/cooja/dist/cooja.jar"
fi
[ -f "$C/tools/cooja/dist/cooja.jar" ] || cooja-build || exit 1
ARGS=()
[ -n "$1" ] && ARGS+=("-quickstart=$(realpath "$1")")
cd "$C/tools/cooja/dist" && exec x86 java -mx1g -Duser.language=en -jar cooja.jar "${ARGS[@]}" -contiki="$C"
EOF
cat > /usr/local/bin/cooja32 <<'EOF'
#!/bin/bash
# RISERVA: COOJA nell'ambiente i386 emulato con qemu-user (stessa base della VM del docente).
# Funziona ma la JVM emulata ogni tanto si blocca (all'avvio o a simulazione in corso): usare `cooja`.
# I nodi compilati per un ambiente non valgono per l'altro: in COOJA premi Clean prima di Compile.
C="${CONTIKI_NG:-$HOME/nsds-contiki-ng}"
[ -f "$C/tools/cooja/dist/cooja.jar" ] || cooja-build || exit 1
ARGS=()
[ -n "$1" ] && ARGS+=("-quickstart=$(realpath "$1")")
cd "$C/tools/cooja/dist" && exec x32 java -mx512m -Duser.language=en -jar cooja.jar "${ARGS[@]}" -contiki="$C"
EOF
cat > /usr/local/bin/cooja-build <<'EOF'
#!/bin/bash
# Compila COOJA (ant jar) nell'ambiente x86_64.
cd "${CONTIKI_NG:-$HOME/nsds-contiki-ng}/tools/cooja" && exec x86 ant jar
EOF
cat > /usr/local/bin/contiki-stop <<'EOF'
#!/bin/bash
# Chiude COOJA e il tunnel del border router rimasti aperti.
sudo pkill -x tunslip6
for p in $(pgrep -f 'java .*-jar [c]ooja\.jar'); do kill "$p"; done
sleep 1
schroot -e --all-sessions 2>/dev/null   # smonta le sessioni rimaste appese
exit 0
EOF
chmod +x /usr/local/bin/{x86,x32,cooja,cooja32,cooja-build,contiki-patch64,contiki-stop}

echo "== 8. Fork del corso, correzione a 64 bit, COOJA"
if [ ! -d "$H/nsds-contiki-ng/.git" ]; then
  sudo -u "$U" git clone https://bitbucket.org/neslabpolimi/nsds-contiki-ng.git "$H/nsds-contiki-ng"
fi
sudo -u "$U" git -C "$H/nsds-contiki-ng" submodule update --init --recursive
sudo -u "$U" -H /usr/local/bin/contiki-patch64
sudo -u "$U" -H /usr/local/bin/cooja-build

echo "== 9. Scrivania: niente blocco schermo, niente proposte di aggiornamento"
sed -i 's/^Prompt=.*/Prompt=never/' /etc/update-manager/release-upgrades 2>/dev/null || true
apt-get remove -y -q update-notifier 2>/dev/null || true
sudo -u "$U" env XDG_RUNTIME_DIR="/run/user/$UID_N" DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/$UID_N/bus" sh -c '
  gsettings set org.gnome.desktop.screensaver lock-enabled false
  gsettings set org.gnome.desktop.session idle-delay 0' 2>/dev/null || true

echo
echo "Fatto. Prova:  cd ~/nsds-contiki-ng/examples/hello-world && make TARGET=native && ./hello-world.native"
echo "       poi:    cooja ~/nsds-contiki-ng/examples/rpl-udp/rpl-udp-cooja.csc"
echo "Nota: in VMPal lo schermo della VM va fissato a 1600x1000@1x (Java 8 non scala sui Retina)."
