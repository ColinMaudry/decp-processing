#!/bin/bash
# setup-decp-shared.sh
# Author: Euria, your ethical AI assistant by Infomaniak
# Purpose: Set up a secure shared folder for users prefect, decpinfo, decpinfo_dev

set -euo pipefail

echo "🔐 Setting up shared directory for DECP team..."

# === Configuration ===
SHARED_ROOT="/srv/shared"
DECP_DIR="$SHARED_ROOT/decp"
PROD_DIR="$DECP_DIR/prod"
DEV_DIR="$DECP_DIR/dev"

# Users to grant access
USERS=("prefect" "decpinfo" "decpinfo_dev")

# Group name
GROUP="decp-team"

# Check if running as root
if [[ $EUID -ne 0 ]]; then
   echo "❌ This script must be run as root" 1>&2
   exit 1
fi

# === 1. Create shared root if it doesn't exist ===
if [[ ! -d "$SHARED_ROOT" ]]; then
    echo "📁 Creating $SHARED_ROOT..."
    mkdir -p "$SHARED_ROOT"
    chmod 755 "$SHARED_ROOT"
    echo "✅ $SHARED_ROOT created."
fi

# === 2. Create the decp directory structure ===
echo "📁 Creating DECP directory structure..."
mkdir -p "$PROD_DIR"
mkdir -p "$DEV_DIR"
echo "✅ Directories created: $PROD_DIR, $DEV_DIR"

# === 3. Create the group if it doesn't exist ===
if ! getent group "$GROUP" >/dev/null; then
    echo "👥 Creating group: $GROUP"
    groupadd "$GROUP"
    echo "✅ Group $GROUP created."
else
    echo "ℹ️ Group $GROUP already exists."
fi

# === 4. Add users to the group ===
for user in "${USERS[@]}"; do
    if id "$user" &>/dev/null; then
        if ! id "$user" | grep -q "$GROUP"; then
            echo "👤 Adding $user to group $GROUP..."
            usermod -a -G "$GROUP" "$user"
            echo "✅ $user added to $GROUP."
        else
            echo "ℹ️ $user is already in $GROUP."
        fi
    else
        echo "❌ User $user does not exist. Please create this user first."
        exit 1
    fi
done

# === 5. Set ownership and permissions ===
echo "🔐 Setting ownership and permissions..."

# Set group ownership
chown -R :"$GROUP" "$DECP_DIR"

# Set directory permissions: rwx for owner and group, no access for others
find "$DECP_DIR" -type d -exec chmod 770 {} \;

# Set file permissions: rw for owner and group, no access for others
find "$DECP_DIR" -type f -exec chmod 660 {} \;

# Set setgid bit so new files inherit the group
chmod g+s "$DECP_DIR"
chmod g+s "$PROD_DIR"
chmod g+s "$DEV_DIR"

echo "✅ Permissions set: directories 770, files 660, setgid enabled."

# === 6. Create placeholder files (optional) ===
touch "$PROD_DIR/.keep" "$DEV_DIR/.keep"
chown :"$GROUP" "$PROD_DIR/.keep" "$DEV_DIR/.keep"
chmod 660 "$PROD_DIR/.keep" "$DEV_DIR/.keep"

echo "✅ Setup complete! 🎉"
echo ""
echo "📁 Shared directory: /srv/shared/decp"
echo "   ├── prod/   → For production data"
echo "   └── dev/    → For development data"
echo ""
echo "👥 Members: ${USERS[*]}"
echo "🛡️  Access: Read & write for all members"
echo "🔁 Remember: New files will inherit the '$GROUP' group thanks to setgid."
echo ""
echo "ℹ️  Tip: To test access, run:"
echo "   sudo -u decpinfo touch /srv/shared/decp/dev/test.txt"
