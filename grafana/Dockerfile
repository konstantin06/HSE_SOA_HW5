FROM grafana/grafana:11.5.2
RUN grafana cli --pluginsDir /var/lib/grafana/plugins plugins install grafana-clickhouse-datasource 4.8.2
COPY provisioning /etc/grafana/provisioning
COPY dashboards /etc/grafana/dashboards
