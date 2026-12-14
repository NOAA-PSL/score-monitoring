#!/bin/bash

# ----------------------------------------------------------------------
# Usage Instructions:
# ----------------------------------------------------------------------
# This script installs all files from the 'scripts/' directory into a
# specified cylc workflow directory, and the matplotlib style sheets of
# 'share/mplstyle/' into 'bin/style_lib/' next to them, where
# figure_style.py looks for them. It
# will prompt the user before overwriting any existing files unless
# the '--force' option is provided.
#
# Usage:
#   ./install_scripts.sh <cylc_workflow_directory> [--force]
#
# Parameters:
#   <cylc_workflow_directory>  - The cylc workflow directory to which the scripts will be installed.
#   [--force]                - Optional flag to overwrite files without prompting.
#
# Example:
#   ./install_scripts.sh cylc_test_flow/
#   ./install_scripts.sh cylc_test_flow/ --force
#
# Notes:
# - Run it from the top of the repository.
# - Ensure the 'scripts/' directory exists and contains the scripts you want to install.
# - Ensure the 'share/mplstyle/' directory exists and contains the style sheets.
# - The cylc workflow  directory must exist.
# - The script will not install scripts if the workflow directory is missing or invalid.
# - The script will ask for user confirmation before overwriting any existing files unless
#   the '--force' option is provided.
# ----------------------------------------------------------------------

# Check if the destination directory is provided
if [ -z "$1" ]; then
  echo "Usage: $0 <cylc_workflow_directory> [--force]"
  exit 1
fi

# Parse arguments
DEST_DIR="$1"
FORCE=false

# Check if '--force' flag is set
if [ "$2" == "--force" ]; then
  FORCE=true
fi

# Check if the destination directory exists
if [ ! -d "$DEST_DIR" ]; then
  echo "Error: The workflow directory '$DEST_DIR' does not exist."
  exit 2
fi

# Define the 'bin/' directory inside the destination
BIN_DIR="$DEST_DIR/bin/"

# Check if the source 'scripts/' directory exists
SOURCE_DIR="scripts/"
if [ ! -d "$SOURCE_DIR" ]; then
  echo "Error: The source directory '$SOURCE_DIR' does not exist."
  exit 3
fi

# Check if the source 'share/mplstyle/' directory of the style sheets exists
STYLE_SOURCE_DIR="share/mplstyle/"
if [ ! -d "$STYLE_SOURCE_DIR" ]; then
  echo "Error: The source directory '$STYLE_SOURCE_DIR' does not exist."
  exit 4
fi

# Create the 'bin/' directory if it doesn't exist
if [ ! -d "$BIN_DIR" ]; then
  echo "Creating 'bin/' directory in '$DEST_DIR'..."
  mkdir "$BIN_DIR"
fi

# Copy a file into a directory (ending in '/'), asking before overwriting an
# existing copy unless '--force' was given
install_file() {
  local file="$1"
  local dest="$2"
  local filename choice
  # Extract the filename from the path
  filename=$(basename "$file")

  # Check if the file already exists in the destination directory
  if [ -e "$dest$filename" ]; then
    # If force is enabled, overwrite without prompting
    if [ "$FORCE" = true ]; then
      cp "$file" "$dest"
      echo "Forced overwrite of '$filename'."
    else
      # Ask the user if they want to overwrite the file
      read -p "File '$filename' already exists in '$dest'. Do you want to overwrite it? (y/n): " choice
      case "$choice" in
        [Yy]*)
          # Overwrite the file
          cp "$file" "$dest"
          echo "Overwritten '$filename'."
          ;;
        [Nn]*)
          # Skip overwriting the file
          echo "Skipped '$filename'."
          ;;
        *)
          # Invalid input, skip the file
          echo "Invalid choice. Skipping '$filename'."
          ;;
      esac
    fi
  else
    # Copy the file if it does not exist
    cp "$file" "$dest"
    echo "Copied '$filename'."
  fi
}

# Loop through each file in the 'scripts/' directory
for file in "$SOURCE_DIR"/*.py; do
  install_file "$file" "$BIN_DIR"
done

echo "Installation of scripts/*.py completed."

# Install the style sheets into 'bin/style_lib/', where figure_style.py finds them
STYLE_DIR="${BIN_DIR}style_lib/"
if [ ! -d "$STYLE_DIR" ]; then
  echo "Creating 'bin/style_lib/' directory in '$DEST_DIR'..."
  mkdir "$STYLE_DIR"
fi

for file in "$STYLE_SOURCE_DIR"/*.mplstyle; do
  install_file "$file" "$STYLE_DIR"
done

echo "Installation of share/mplstyle/*.mplstyle completed."

