FROM nginx:1.27-alpine

# Remove default nginx config
RUN rm /etc/nginx/conf.d/default.conf

# Copy site config
COPY nginx.conf /etc/nginx/conf.d/webconsole.conf

# Copy static files
COPY index.html        /usr/share/nginx/html/index.html
COPY stargraph.html    /usr/share/nginx/html/stargraph.html
COPY console.html      /usr/share/nginx/html/console.html
COPY stardata.html     /usr/share/nginx/html/stardata.html
COPY etl-cdc.html      /usr/share/nginx/html/etl-cdc.html
COPY etl-flink.html    /usr/share/nginx/html/etl-flink.html
COPY etl-sqlmesh.html  /usr/share/nginx/html/etl-sqlmesh.html

EXPOSE 80

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
  CMD wget -qO- http://localhost/healthz || exit 1
