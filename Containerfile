FROM python:3.11
LABEL maintainer="Alexander Zaft"
LABEL RUN="podman run --rm -P -d IMAGE"

WORKDIR /src

COPY . /src/

RUN pip install /src

ADD entrypoint.sh /

ENTRYPOINT ["/entrypoint.sh"]

