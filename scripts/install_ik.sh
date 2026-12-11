#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mode=${1:-install}
container=ik-sync-lab-20261211-es
archive=.runtime/elasticsearch-analysis-ik-8.17.0.zip
sha=8426e752b16efacc13a7098ca84b08a61a163d1778570697636f45efeffe4c1a
wait_es() {
  for i in $(seq 1 90); do
    if curl --noproxy '*' -fsS 'http://127.0.0.1:19200/_cluster/health?wait_for_status=yellow&timeout=2s' >/dev/null; then return; fi
    sleep 2
  done
  echo 'Elasticsearch未在180秒内就绪' >&2; return 1
}
case "$mode" in
  install)
    mkdir -p .runtime
    curl --fail --location --retry 3 -o "$archive" https://release.infinilabs.com/analysis-ik/stable/elasticsearch-analysis-ik-8.17.0.zip
    printf '%s  %s\n' "$sha" "$archive" | sha256sum --check
    docker cp "$archive" "$container:/tmp/ik-8.17.0.zip"
    docker exec -u 0 "$container" /usr/share/elasticsearch/bin/elasticsearch-plugin install --batch file:///tmp/ik-8.17.0.zip
    docker exec -u 0 "$container" rm /tmp/ik-8.17.0.zip
    docker restart "$container"
    wait_es
    echo '原始官方词典已就绪；先执行requests/01、02基线请求，再运行dictionary模式。'
    ;;
  dictionary)
    docker cp config/custom.dic "$container:/usr/share/elasticsearch/config/analysis-ik/custom.dic"
    docker cp config/IKAnalyzer.cfg.xml "$container:/usr/share/elasticsearch/config/analysis-ik/IKAnalyzer.cfg.xml"
    docker exec -u 0 "$container" chown 1000:0 /usr/share/elasticsearch/config/analysis-ik/custom.dic /usr/share/elasticsearch/config/analysis-ik/IKAnalyzer.cfg.xml
    docker restart "$container"
    wait_es
    echo '自定义词典已生效；执行requests/03、04请求核对。'
    ;;
  *) echo '用法：bash scripts/install_ik.sh install|dictionary' >&2; exit 2 ;;
esac
