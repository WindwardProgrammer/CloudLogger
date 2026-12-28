#!/bin/bash
set -e

echo "=== InfluxDB Bucket Initialization ==="

# Wait for InfluxDB to be ready
echo "Waiting for InfluxDB to be ready..."
for i in $(seq 1 30); do
    if curl -s -f http://influxdb2:8086/ping > /dev/null 2>&1; then
        echo "✓ InfluxDB is ready!"
        break
    fi
    echo "Attempt $i/30 - InfluxDB not ready yet..."
    sleep 2
done

# Read token from secret
if [ -f /run/secrets/influxdb2-admin-token ]; then
    TOKEN=$(cat /run/secrets/influxdb2-admin-token | tr -d '"\n')
else
    echo "ERROR: Secret file not found at /run/secrets/influxdb2-admin-token"
    exit 1
fi

if [ -z "$TOKEN" ]; then
    echo "ERROR: Token is empty"
    exit 1
fi


# Get organization ID
ORG_NAME="TestOrg"
echo "Fetching org ID for '$ORG_NAME'..."
ORG_RESPONSE=$(curl -s "http://influxdb2:8086/api/v2/orgs?name=$ORG_NAME" \
    -H "Authorization: Token $TOKEN")

# Flatten JSON and extract ORG_ID (handles multi-line responses)
ORG_ID=$(echo "$ORG_RESPONSE" | tr -d '\n\r\t ' | sed -n 's/.*"id":"\([^"]*\)".*/\1/p' | head -1)

if [ -z "$ORG_ID" ]; then
    echo "ERROR: Could not extract org ID. Response was: $ORG_RESPONSE"
    exit 1
fi

echo "✓ Organization ID: $ORG_ID"

# Create bucket function: create_bucket <name> [retention in seconds; 0 = keep forever]
# Only applies to new buckets: the retention of an existing bucket is not changed.
create_bucket() {
    BUCKET_NAME="$1"
    RETENTION_S="${2:-0}"
    
    echo "Checking if bucket '$BUCKET_NAME' exists..."
    
    # Get list of buckets (capture ALL response first)
    BUCKETS_JSON=$(curl -s "http://influxdb2:8086/api/v2/buckets" \
        -H "Authorization: Token $TOKEN")
    
    # Check if bucket exists using grep - count may be 0 (no match)
    EXISTS=$(echo "$BUCKETS_JSON" | grep -c "\"name\":\"$BUCKET_NAME\"" || true)
    
    if [ "$EXISTS" -gt 0 ]; then
        echo "✓ Bucket '$BUCKET_NAME' already exists"
        return 0
    fi
    
    echo "Creating bucket '$BUCKET_NAME'..."
    CREATE_RESPONSE=$(curl -s -X POST "http://influxdb2:8086/api/v2/buckets" \
        -H "Content-Type: application/json" \
        -H "Authorization: Token $TOKEN" \
        -d "{\"name\": \"$BUCKET_NAME\", \"orgID\": \"$ORG_ID\", \"retentionRules\": [{\"type\": \"expire\", \"everySeconds\": $RETENTION_S}]}")
    
    echo "Response: $CREATE_RESPONSE"
    echo "✓ Bucket '$BUCKET_NAME' created"
}

# Create both buckets
# Inbox: 7 days retention. Needs to clear itself for stability.
# TODO: Separate chron script for clearing out successfully processed messages. 
create_bucket "Inbox" $((7 * 24 * 60 * 60))
create_bucket "Data"

echo ""
echo "=== All buckets configured ==="

# List all buckets for confirmation
curl -s "http://influxdb2:8086/api/v2/buckets" \
    -H "Authorization: Token $TOKEN"