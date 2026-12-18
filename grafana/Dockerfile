FROM grafana/grafana:11.3.0

# ClickHouse eklentisi build sırasında indirilir (çalışırken internet gerekmez)
ARG CH_PLUGIN_VERSION=4.4.0
USER root
RUN mkdir -p /opt/grafana-plugins \
 && grafana cli --pluginsDir /opt/grafana-plugins plugins install grafana-clickhouse-datasource ${CH_PLUGIN_VERSION} \
 && chown -R 472:0 /opt/grafana-plugins
USER 472
ENV GF_PATHS_PLUGINS=/opt/grafana-plugins
