#!/bin/bash
# backup_solr.sh

#  Before running this script, make sure your instance has the necessary permissions to run push the backup to s3.
# If you are running it in your local and you have access to s3 buckets, you can past your access keys in the terminal and then run the script

# --- Configuration ---
# The main directory where Solr is installed (parent of server/)
SOLR_INSTALL_DIR="/opt/solr"

# The directory where Solr stores its data, logs, etc.
# This is often /var/solr/data, but check your 'solr.in.sh' or service file.
SOLR_DATA_HOME="/var/solr/data"

# The name of your S3 bucket
S3_BUCKET_NAME= "" #  add your bucket name

# --- Script Logic ---
set -e # Exit immediately if a command exits with a non-zero status.

echo "--- Starting Solr Backup ---"

# Generate a timestamp for the backup file
TIMESTAMP=$(date +"%Y%m%d_%H%M%S")
BACKUP_FILENAME="solr_backup_${TIMESTAMP}.tar.gz"
TEMP_BACKUP_DIR="/home/solr_backup_${TIMESTAMP}"
BACKUP_FILE_PATH="/home/${BACKUP_FILENAME}"

echo "1. Stopping Solr service to ensure data consistency..."

#  The following step is better, stop solr before backup, uncomment the following 2 commands, if you are a daredevil like me, l
# eave the section as it and run it on production :)
#
#
# Use the correct service name for your setup
#sudo systemctl stop solr
# Give it a moment to shut down gracefully
#sleep 10

echo "2. Creating temporary backup directory: ${TEMP_BACKUP_DIR}"
mkdir -p "${TEMP_BACKUP_DIR}"

echo "3. Copying Solr home data and configuration..."
# We copy the entire data home, which includes configs (conf/) and data (data/) for each core.
if [ -d "$SOLR_DATA_HOME" ]; then
    sudo cp -R "${SOLR_DATA_HOME}/." "${TEMP_BACKUP_DIR}/"
else
    echo "ERROR: Solr data home directory ${SOLR_DATA_HOME} not found!"
    sudo systemctl start solr # Restart solr before exiting
    exit 1
fi

echo "4. Creating compressed archive: ${BACKUP_FILE_PATH}"
# Go into the temp directory to create the archive with relative paths
cd "${TEMP_BACKUP_DIR}"
sudo tar -czf "${BACKUP_FILE_PATH}" .
cd - # Go back to the previous directory

echo "5. Uploading backup to S3 bucket: s3://${S3_BUCKET_NAME}/${BACKUP_FILENAME}"
# The EC2 instance needs an IAM role with s3:PutObject permission
aws s3 cp "${BACKUP_FILE_PATH}" "s3://${S3_BUCKET_NAME}/${BACKUP_FILENAME}"

echo "6. Cleaning up temporary files..."
sudo rm -rf "${TEMP_BACKUP_DIR}"
sudo rm -f "${BACKUP_FILE_PATH}"

echo "7. Restarting Solr service..."

#  Only uncomment the following comment if you have stopped solr, else ignore



#sudo systemctl start solr


echo "--- Solr Backup and Upload Complete ---"
echo "Backup file is available at: s3://${S3_BUCKET_NAME}/${BACKUP_FILENAME}"
