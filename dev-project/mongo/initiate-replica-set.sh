#!/usr/bin/env bash
set -e

echo
echo 'INITIALIZING MONGODB REPLICASET'
echo

MONGO_URI="mongodb://$TAP_MONGODB_ROOT_USER:$TAP_MONGODB_ROOT_PASSWORD@$TAP_MONGODB_HOST:$TAP_MONGODB_PORT/?tls=true&tlsAllowInvalidCertificates=true&authSource=admin&directConnection=true"

mongosh "${MONGO_URI}" <<EOF
rs.initiate({_id: "rs0", members: [{_id: 0, host: '$TAP_MONGODB_HOST:$TAP_MONGODB_PORT'}]});
EOF

# Wait for the single-node replica set to elect a writable primary before
# seeding collections, since rs.initiate() returns asynchronously.
PRIMARY_READY=0
DEADLINE=$((SECONDS + 60))
while (( SECONDS < DEADLINE )); do
    if [ "$(mongosh "${MONGO_URI}&connectTimeoutMS=2000&serverSelectionTimeoutMS=2000" --quiet --eval 'db.hello().isWritablePrimary' 2>/dev/null | tr -d '\r\n')" = "true" ]; then
        PRIMARY_READY=1
        break
    fi
    sleep 1
done

if [ "${PRIMARY_READY}" != "1" ]; then
    echo "ERROR: MongoDB replica set rs0 did not elect a writable primary within 60s." >&2
    exit 1
fi
