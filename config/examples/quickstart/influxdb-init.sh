#!/bin/sh
# The shipped Zigbee2MQTT bridge-health route writes to a second bucket.
set -e
influx bucket create --name metrics --org "$DOCKER_INFLUXDB_INIT_ORG"
