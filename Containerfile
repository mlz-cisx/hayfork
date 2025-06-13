FROM python:3.11
LABEL maintainer="Alexander Zaft"
LABEL RUN="podman run --rm -P -d IMAGE"

WORKDIR /src

ADD requirements.txt /src/requirements.txt

RUN pip install --no-cache-dir --upgrade -r /src/requirements.txt

ADD entrypoint.sh /
ADD hayfork/ /src/hayfork/

ENTRYPOINT ["/entrypoint.sh"]

