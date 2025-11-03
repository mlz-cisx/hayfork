import hashlib
import json
import os
import shutil
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import mlzlog
import pika
import requests


class PreconditionFailed(RuntimeError):
    """Request precondition failed."""


@dataclass
class Message:
    dataset_id: str
    datablock_id: str
    filepath: str


@dataclass
class DataFile:
    path: str
    size: int
    time: str
    chk: str | None = None
    uid: str | None = None
    gid: str | None = None
    perm: str | None = None


# TODO: pure dict enough?
@dataclass
class OrigDataBlockUpdate:
    size: float
    dataFileList: list[DataFile]


class Consumer:
    def __init__(self, cfg):
        self.cfg = cfg
        self.token = None
        self.expires = None
        self.channel = None

    def setup_rabbitmq(self):
        mlzlog.log.info("Connecting to %s:%s, vhost %s as user %s",
                        self.cfg.rmq_host, self.cfg.rmq_port,
                        self.cfg.rmq_vhost, self.cfg.rmq_user)
        connection = pika.BlockingConnection(pika.ConnectionParameters(
            self.cfg.rmq_host,
            self.cfg.rmq_port,
            self.cfg.rmq_vhost,
            pika.PlainCredentials(self.cfg.rmq_user, self.cfg.rmq_pw),
        ))
        channel = connection.channel()
        mlzlog.log.info("Decrlaring queue %s", self.cfg.rmq_queue)
        channel.basic_qos(prefetch_count=1)
        channel.basic_consume(queue=self.cfg.rmq_queue,
                              on_message_callback=self.callback)
        mlzlog.log.info("Starting to consume. Waiting for messages...")
        channel.start_consuming()

    def callback(self, ch, method, _properties, body):
        try:
            # parse message
            msg = Message(**json.loads(body))
            mlzlog.log.info("Recieved message %r", msg)
            # hash
            path = Path(msg.filepath)
            with path.open("rb", buffering=0) as f:
                filehash = hashlib.file_digest(f, "sha256").hexdigest()
            mlzlog.log.info("hash: %s", filehash)
            self.work(msg, filehash)
            self.update_scicat(msg, filehash)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:  # noqa: BLE001
            mlzlog.log.exception(
                "Failed to process message. "
                "Body: %r, Error: %r",
                body,
                e,
            )
            # ATTENTION: if no dead letter exchange is configured for the queue,
            # this will discard messages which threw an exception
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    def check_login(self):
        if self.token and self.expires and \
           self.expires.timestamp() > datetime.now(tz=UTC).timestamp():
            return
        credentials = {"username": self.cfg.sc_user,
                       "password": self.cfg.sc_pw}
        r = requests.post(
            f"{self.cfg.sc_host}/api/v3/auth/ldap", json=credentials, timeout=5)
        data = r.json()
        self.token = "Bearer " + data.get("access_token")
        # created has offset Z == UTC
        self.expires = datetime.fromisoformat(data["created"]) \
            + timedelta(seconds=data["ttl"])

    def update_scicat(self, msg, filehash):
        while True:
            try:
                self.update_dataset(msg, filehash)
            except PreconditionFailed:
                mlzlog.log.info("Got HTTP 412, retrying dataset update")
                time.sleep(0.05)
                continue
            break
        while True:
            try:
                self.update_datablock(msg, filehash)
            except PreconditionFailed:
                mlzlog.log.info("Got HTTP 412, retrying datablock update")
                time.sleep(0.05)
                continue
            break

    def update_dataset(self, msg, _filehash):
        self.check_login()
        headers = {"Authorization": self.token}
        r = requests.get(f"{self.cfg.sc_host}/api/v3/datasets/{msg.dataset_id}",
                         headers=headers, timeout=5)
        old = r.json()
        current_folder = old.get("sourceFolder")
        source_folder = self.get_updated_source_folder(msg, current_folder)
        sfh = self.get_source_folder_host(msg)
        if old.get("sourceFolderHost") == sfh and current_folder == source_folder:
            return
        h = headers | {
            "If-Unmodified-Since": r.headers["Date"], "If-Match": r.headers["ETag"]}
        update = {
            "sourceFolderHost": sfh,
            "sourceFolder": source_folder,
        }
        r = requests.patch(
            f"{self.cfg.sc_host}/api/v3/datasets/{msg.dataset_id}",
            headers=h,
            json=update,
            timeout=5,
        )
        if r.status_code == 412:
            raise PreconditionFailed
        r.raise_for_status()
        mlzlog.log.info("sourceFolderHost update result: %r", r)

    def update_datablock(self, msg, _filehash):
        self.check_login()
        headers = {"Authorization": self.token}

        r = requests.get(f"{self.cfg.sc_host}/api/v3/origdatablocks/{msg.datablock_id}",
                         headers=headers, timeout=5)
        old = r.json()
        # TODO: compare dataset_id for sanity check
        # TODO: depends on https://github.com/SciCatProject/scicat-backend-next/issues/1969
        #       otherwise change this
        h = headers | {
            "If-Unmodified-Since": r.headers["Date"], "If-Match": r.headers["ETag"]}
        new = []
        for file in old["dataFileList"]:
            # are in response but not valid for patch
            file.pop("_id", None)
            file.pop("id", None)
            if file["path"] == msg.filepath:
                new.append(file | {"chk": hash})
            else:
                # rest should not change
                new.append(file)
        update = {"size": old["size"], "dataFileList": new}
        # TODO: retry on 412
        r = requests.patch(
            f"{self.cfg.sc_host}/api/v3/origdatablocks/{msg.datablock_id}",
            headers=h,
            json=update,
            timeout=5,
        )
        if r.status_code == 412:
            raise PreconditionFailed
        r.raise_for_status()

    def run(self):
        self.setup_rabbitmq()

    def work(self, msg):
        """Do the work of copying the file.

        Should be implemented in subclasses. Returns the hash of the copied file.
        """
        # TODO: should we check if the file exists and the hashes match?
        raise NotImplementedError

    def get_source_folder_host(self, msg):
        """Get the implementation specific sourceFolderHost."""
        raise NotImplementedError

    def get_updated_source_folder(self, msg, current_folder):
        """Get the new sourceFolder if needed."""
        raise NotImplementedError


class NFSConsumer(Consumer):
    def work(self, msg, _hash):
        # copy
        path = Path(msg.filepath)
        dest = self.cfg.dest / path.relative_to(self.cfg.src)
        mlzlog.log.info("%s -> %s", path, dest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, dest)

    def get_source_folder_host(self, _msg):
        # TODO: From another config var?
        return "nfs://jcnsnfs.jcns.frm2.tum.de"

    def get_updated_source_folder(self, _msg, current_folder):
        if self.cfg.sf_rewrite is None:
            return current_folder
        orig, new = self.cfg.sf_rewrite
        if Path(current_folder).is_relative_to(new):
            return current_folder
        return str(new / Path(current_folder).relative_to(orig))


class S3Consumer(Consumer):
    pass


@dataclass
class Config:
    consumerclass: type[Consumer]
    sc_host: str
    sc_user: str
    sc_pw: str
    rmq_host: str
    rmq_port: int
    rmq_queue: str
    rmq_user: str
    rmq_pw: str
    sf_rewrite = None
    rmq_vhost: str = "/"
    src: Path = Path("/data")
    dest: Path = Path("/dest")



def get_config():
    consumer = os.environ.get("HAYFORK_CONSUMER")
    if consumer == "NFS":
        consumer = NFSConsumer
    elif consumer == "S3":
        consumer = S3Consumer
    else:
        raise ValueError(
            "No consumer type found! Specify one of 'NFS' or 'S3' in HAYFORK_CONSUMER",
        )
    sc_host = os.environ.get("SCICAT_HOST")
    if sc_host is None:
        raise ValueError("No SciCat host configured!")
    sc_user = os.environ.get("SCICAT_USER")
    if sc_user is None:
        raise ValueError("No SciCat user configured!")
    sc_pw = os.environ.get("SCICAT_PASSWORD")
    if sc_pw is None:
        raise ValueError("No SciCat password configured!")
    rmq_host = os.environ.get("RMQ_HOST")
    if rmq_host is None:
        raise ValueError("No RabbitMQ host configured!")
    rmq_port = os.environ.get("RMQ_PORT")
    if rmq_port is None:
        raise ValueError("No RabbitMQ port configured!")
    rmq_queue = os.environ.get("RMQ_QUEUE")
    if rmq_queue is None:
        raise ValueError("No RabbitMQ queue configured!")
    rmq_user = os.environ.get("RMQ_USER")
    if rmq_user is None:
        raise ValueError("No RabbitMQ user configured for login!")
    rmq_pw = os.environ.get("RMQ_PASSWORD")
    if rmq_pw is None:
        raise ValueError("No RabbitMQ password configured for login!")
    config = Config(consumer, sc_host, sc_user, sc_pw, rmq_host,
                    rmq_port, rmq_queue, rmq_user, rmq_pw)
    if (rmq_vhost := os.environ.get("RMQ_VHOST")) is not None:
        config.rmq_vhost = rmq_vhost
    if (src := os.environ.get("HAYFORK_SRC")) is not None:
        config.src = Path(src)
    if (dest := os.environ.get("HAYFORK_DEST")) is not None:
        config.dest = Path(dest)
    if (sf_rewrite := os.environ.get("HAYFORK_SOURCE_FOLDER_REWRITE")) is not None:
        if ":" not in sf_rewrite:
            raise ValueError(
                "HAYFORK_SOURCE_FOLDER_REWRITE should be formatted like original_prefix:new_prefix",
            )
        orig, new = sf_rewrite.split(":")
        config.sf_rewrite = (Path(orig), Path(new))
    return config


def main():
    config = get_config()
    mlzlog.initLogging("hayfork", rootlevel="info",
                       logdir=None)  # only to console
    consumer = config.consumerclass(config)
    consumer.run()


if __name__ == "__main__":
    main()

# in ingestor client
# channel.basic_publish(exchange="",
#                       routing_key="task_queue",
#                       body=message,
#                       porperties=pika.BasicProperties(
#                           delivery_mode = pika.DeliveryMode.Persistent,
#                       ))
