#!/usr/bin/env bash
set -euo pipefail

if [[ $(id -u) -ne 0 || $# -ne 1 || ! $1 =~ ^(agent|controller|both)$ ]]; then
  echo 'Usage: sudo bash deploy/install.sh agent|controller|both' >&2
  exit 1
fi

cd -- "$(dirname -- "$0")/.."
if ! id kt-deploy >/dev/null 2>&1; then
  useradd --system --user-group --no-create-home --shell /usr/sbin/nologin kt-deploy
fi

install -d -m 0755 /opt/kt-deployment/cluster
install -d -m 0750 -o root -g kt-deploy /etc/kt-deployment
install -m 0644 cluster/*.py /opt/kt-deployment/cluster/

if [[ $1 == agent || $1 == both ]]; then
  install -m 0644 deploy/kt-agent.service /etc/systemd/system/
fi
if [[ $1 == controller || $1 == both ]]; then
  install -m 0644 deploy/kt-controller.service /etc/systemd/system/
  if [[ ! -e /etc/kt-deployment/controller.json ]]; then
    install -m 0640 -o root -g kt-deploy deploy/controller.example.json /etc/kt-deployment/controller.json
  fi
fi

systemctl daemon-reload
echo 'Create the environment files and review the controller host list before starting the services.'
