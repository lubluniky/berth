# The main process of a berth GPU machine: sh -c THIS berth IDLE_SECONDS.
# It keeps sshd up and ends when nobody works here any more; Runpod then deletes the whole
# machine. That needs no key, no network and no other machine. Only sh, sleep and mkdir are
# taken from the image, and no single check can stop the clock: what cannot be asked in time
# counts as "no work seen".
idle=${1:-1800}
d=/run/berth
mkdir -p $d /run/sshd /etc/ssh

number() { case $1 in ""|*[!0-9]*|??????????????????*) return 1 ;; esac; }
clock() { read -r now _ </proc/uptime; now=${now%.*}; }
get() { v=; { read -r v <"$d/$1"; } 2>/dev/null; number "$v" || v=$2; } # a number from a file, or else $2

ssh_server() {
	printf '%s\n' "$PUBLIC_KEY" >$d/authorized_keys
	# A login is work, even when its command is over before the next look.
	[ -e /etc/ssh/sshrc ] || echo 'read -r u _ </proc/uptime; echo "${u%.*}" >/run/berth/login' >/etc/ssh/sshrc
	find_sshd || { # stdin is closed: nobody can answer a question
		export DEBIAN_FRONTEND=noninteractive
		if command -v apt-get; then apt-get update && apt-get install -y --no-install-recommends openssh-server
		elif command -v apk; then apk add openssh
		elif command -v dnf; then dnf install -y openssh-server
		elif command -v yum; then yum install -y openssh-server
		fi
		find_sshd
	}
	ssh-keygen -A
	set -- -D -e -p 22 -o "AuthorizedKeysFile=$d/authorized_keys" -o PermitRootLogin=prohibit-password -o PasswordAuthentication=no
	while :; do
		# Sessions get the search path of the image, which sshd alone would not give them.
		"$sshd" "$@" -o "SetEnv=PATH=\"$PATH\"${LD_LIBRARY_PATH:+ LD_LIBRARY_PATH=\"$LD_LIBRARY_PATH\"}"
		sleep 1
		"$sshd" "$@" # an old sshd does not know SetEnv
		sleep 5
	done
}
find_sshd() {
	for sshd in /usr/sbin/sshd /usr/local/sbin/sshd /usr/bin/sshd; do [ -x $sshd ] && return; done
	return 1
}

running() { # a finished child stays visible as Z until it is waited for
	{ read -r s <"/proc/$1/stat"; } 2>/dev/null || return 1
	s=${s##*) }
	[ "${s%% *}" != Z ]
}

ask_gpu() { # sets gpu to the load of the busiest card in percent, or ?
	gpu='?'
	for f in /sys/class/drm/card*/device/gpu_busy_percent; do # AMD
		v=; { read -r v <"$f"; } 2>/dev/null
		number "$v" && { [ "$gpu" = '?' ] || [ "$v" -gt "$gpu" ]; } && gpu=$v
	done
	command -v nvidia-smi >/dev/null || return
	[ -n "$smi" ] && running "$smi" && return # an old one still hangs: no second one
	nvidia-smi --query-gpu=utilization.gpu --format=csv,noheader,nounits >$d/gpu 2>/dev/null </dev/null &
	smi=$! n=0
	while running $smi; do
		n=$((n + 1))
		[ $n -gt 10 ] && { kill -9 $smi; return; }
		sleep 1
	done
	while read -r v; do
		number "$v" && { [ "$gpu" = '?' ] || [ "$v" -gt "$gpu" ]; } && gpu=$v
	done <$d/gpu
}

add_up() { # sets cpu (ticks) and io (bytes) to the sums over everything that may be work
	cpu=0 io=0
	for p in /proc/[0-9]*; do
		s=; { read -r s <"$p/stat"; } 2>/dev/null || continue
		name=${s#*(}; name=${name%)*}
		case $name in sshd*|watch|top|htop|btop|nvtop|nvidia-smi|gpustat) continue ;; esac # looking on is not work
		set -- ${s##*) }
		pid=${p#/proc/}
		[ "$pid" = $$ ] || [ "$pid" = "$self" ] || [ "$2" = "$self" ] && continue
		cpu=$((cpu + ${12:-0} + ${13:-0} + ${14:-0} + ${15:-0})) # children that ended are in there too
		{ while read -r k v; do
			case $k in rchar:|wchar:) number "$v" && io=$((io + v)) ;; esac
		done <"$p/io"; } 2>/dev/null
	done
}

tell() { # one line into every open session; a stuck terminal must not hold us up
	(
		pids=
		for t in /dev/pts/[0-9]*; do
			[ -c "$t" ] || continue
			printf '\r\n*** berth: %s ***\r\n' "$1" >"$t" &
			pids="$pids $!"
		done
		for p in /proc/[0-9]*; do # commands without a terminal hear it on stderr
			s=; { read -r s <"$p/stat"; } 2>/dev/null || continue
			set -- "$1" ${s##*) }
			s=; { read -r s <"/proc/$3/stat"; } 2>/dev/null || continue
			case $s in *"(sshd"*) ;; *) continue ;; esac
			[ -p "$p/fd/2" ] || continue
			printf '*** berth: %s ***\n' "$1" >"$p/fd/2" &
			pids="$pids $!"
		done
		sleep 2
		kill -9 $pids
	) >/dev/null 2>&1 &
}

guard() {
	read -r self _ </proc/self/stat
	smi= told=
	clock; get since "$now"; since=$v
	[ "$since" -gt "$now" ] && since=$now
	add_up; cpu0=$cpu io0=$io then=$now
	while :; do
		sleep 15
		clock; ask_gpu; add_up; clock
		t=$((now - then)); [ $t -lt 1 ] && t=1
		c=$((cpu - cpu0)) i=$((io - io0)) why=-
		cpu0=$cpu io0=$io then=$now
		# Less than before: something that had worked has ended.
		[ $c -lt 0 ] && c=$((-c)); [ $i -lt 0 ] && i=$((-i))
		if [ "$gpu" != '?' ] && [ "$gpu" -ge 2 ]; then why=gpu
		elif [ $c -ge $((10 * t)) ]; then why=cpu     # a tenth of a core
		elif [ $i -ge $((524288 * t)) ]; then why=io  # half a megabyte a second
		fi
		get login 0
		[ $why != - ] && since=$now
		[ "$v" -gt "$since" ] && [ "$v" -le "$now" ] && since=$v why=login
		echo "$since" >$d/since
		get keep 0; keep=$v
		[ "$keep" -gt $((now + 14460)) ] && keep=$((now + 14460))
		end=$((since + idle)); [ "$keep" -gt $end ] && end=$keep
		echo "berth $now $since $idle $keep $end $gpu $why" >$d/state
		left=$((end - now)) early=300
		[ $idle -lt 600 ] && early=$((idle / 2))
		if [ $left -le 0 ]; then
			tell "this machine is deleted now"
			sleep 1
			return 9
		elif [ $left -gt $early ]; then told=
		elif [ -z "$told" ] || { [ "$told" = early ] && [ $left -le 60 ]; }; then
			told=${told:+last}; told=${told:-early}
			tell "nobody works here: in $((left / 60)) min $((left % 60)) s this machine and everything on it is deleted. Fetch your files, or: berth gpu keep $BERTH_GPU --for 2h"
		fi
	done
}

ssh_server >$d/sshd.log 2>&1 </dev/null &
while :; do # a full disk must hold nothing up: neither the log nor the end needs a file
	log=/dev/null; { echo >$d/guard.log; } 2>/dev/null && log=$d/guard.log
	(guard) 2>$log
	[ $? -eq 9 ] && exit 0
	sleep 1
done
