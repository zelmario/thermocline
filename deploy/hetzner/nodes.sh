# Sourced by bootstrap.sh and test/*/stage.sh, with HDIR this directory, PUB the
# public_ips output and PRIV the private_ips output. Defines ip NODE and $SSH.
#
# A node in private_only has no public address. ip names its private one, and
# the ssh config written here reaches the private network through the app node.
ip() {
  local a; a=$(echo "$PUB" | jq -r --arg k "$1" '.[$k] // ""')
  [ -n "$a" ] && echo "$a" || echo "$PRIV" | jq -r --arg k "$1" '.[$k]'
}
cat > "$HDIR/.ssh_config" <<CFG
Host 10.20.*
  ProxyJump root@$(echo "$PUB" | jq -r '.app // ""')
Host *
  UserKnownHostsFile $HDIR/.known_hosts
  StrictHostKeyChecking accept-new
  ConnectTimeout 10
  BatchMode yes
  ServerAliveInterval 30
CFG
SSH="ssh -F $HDIR/.ssh_config"
