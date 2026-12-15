FROM nginx:1.27-alpine

# Remove default nginx config
RUN rm /etc/nginx/conf.d/default.conf

# Copy site config (lives next to this Dockerfile)
COPY docker/webconsole/nginx.conf /etc/nginx/conf.d/webconsole.conf

# --- Static HTML files ---
# console/ is the single source of truth for all ETL/index pages.
# docker/webconsole/ no longer keeps its own copies — they were a
# second source of truth that caused stale-UI bugs when one was edited
# but the image was not rebuilt from the right path.
COPY console/etl-flink.html   /usr/share/nginx/html/etl-flink.html
COPY console/etl-cdc.html     /usr/share/nginx/html/etl-cdc.html
COPY console/etl-sqlmesh.html /usr/share/nginx/html/etl-sqlmesh.html
COPY console/index.html       /usr/share/nginx/html/index.html

# These pages do not have a console/ counterpart; kept here.
COPY docker/webconsole/console.html          /usr/share/nginx/html/console.html
COPY docker/webconsole/stardata.html         /usr/share/nginx/html/stardata.html
COPY docker/webconsole/cdc-replication.html  /usr/share/nginx/html/cdc-replication.html

EXPOSE 80

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
  CMD wget -qO- http://localhost/healthz || exit 1
