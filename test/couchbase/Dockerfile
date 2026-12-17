FROM couchbase/server:8.0.4@sha256:545478c10ae29551407bdc919fc0b4588000d12cc074fcb7096667edec52d15b

COPY --chown=1000:1000 --chmod=0755 configure.sh /configure.sh

USER couchbase

EXPOSE 8091 11210

CMD ["/configure.sh"]
