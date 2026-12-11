# Embedded by the local worker init and activate subcommands.
set -euo pipefail
export LC_ALL=C
umask 077
fail() { echo "kapella worker: $*" >&2; exit 1; }
(( EUID == 0 )) || fail "run this command as root"
dir=/etc/kapella
[[ -d "$dir" ]] || install -d -m 0755 "$dir"
exec 9<"$dir"
flock -x 9
tmp=$(mktemp -d "$dir/.enroll.XXXXXXXX")
trap 'rm -rf -- "$tmp"' EXIT

subject() { openssl x509 -in "$1" -noout -subject -nameopt RFC2253; }

case "$1" in
init)
    master=$2
    name=$3
    [[ $name =~ ^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$ ]] || fail "invalid worker name (1-64 letters, digits, dot, dash or underscore)"
    printf 'KAPELLA_MASTER=%s\n' "$master" > "$tmp/musikant.env"
    printf '%s\n' "$name" > "$tmp/worker.name"
    for file in musikant.env worker.name; do
        if [[ -e "$dir/$file" ]]; then
            cmp -s "$tmp/$file" "$dir/$file" || fail "requested value conflicts with $dir/$file"
        fi
    done
    if [[ -e "$dir/tls.pem" ]]; then
        [[ $(subject "$dir/tls.pem") == "subject=CN=$name" ]] || fail "worker name conflicts with installed certificate"
        [[ -s "$dir/tls.key" ]] || fail "installed certificate is missing its key"
    fi
    if [[ ! -e "$dir/tls.key" ]]; then
        openssl genpkey -quiet -algorithm RSA -pkeyopt rsa_keygen_bits:3072 -out "$tmp/tls.key"
        mv -T "$tmp/tls.key" "$dir/tls.key"
    fi
    openssl req -new -key "$dir/tls.key" -subj "/CN=$name" -out "$tmp/node.csr"
    for file in musikant.env worker.name; do
        [[ -e "$dir/$file" ]] || mv -T "$tmp/$file" "$dir/$file"
    done
    cat "$tmp/node.csr"
    ;;
activate)
    [[ -s "$dir/musikant.env" && -s "$dir/worker.name" && -s "$dir/tls.key" ]] || fail "run kapella worker init first"
    # Serialize only public certificates, even if an input PEM contains other objects.
    openssl x509 -in "$2" -out "$tmp/tls.pem"
    openssl x509 -in "$3" -out "$tmp/ca.pem"
    openssl verify -purpose sslclient -CAfile "$tmp/ca.pem" -no-CApath -no-CAstore "$tmp/tls.pem" >&2
    usage=$(openssl x509 -in "$tmp/tls.pem" -noout -ext extendedKeyUsage)
    [[ "$usage" == *"TLS Web Client Authentication"* ]] || fail "missing clientAuth usage"
    [[ $(subject "$tmp/tls.pem") == "subject=CN=$(cat "$dir/worker.name")" ]] || fail "wrong worker name"
    openssl pkey -in "$dir/tls.key" -pubout -out "$tmp/key.pub"
    openssl x509 -in "$tmp/tls.pem" -noout -pubkey > "$tmp/cert.pub"
    cmp -s "$tmp/key.pub" "$tmp/cert.pub" || fail "certificate does not match local key"
    for file in ca.pem tls.pem; do
        if [[ -e "$dir/$file" ]]; then
            cmp -s "$tmp/$file" "$dir/$file" || fail "different $file already installed; use the certificate rotation procedure"
        fi
    done
    chmod 0644 "$tmp/ca.pem" "$tmp/tls.pem"
    for file in ca.pem tls.pem; do
        [[ -e "$dir/$file" ]] || mv -T "$tmp/$file" "$dir/$file"
    done
    systemctl enable --now musikant.service
    ;;
esac
