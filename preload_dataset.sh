#!/bin/bash

# Script to extract and reorganize Azure Functions dataset
# Usage: ./extract_azure_functions.sh [path_to_tar_xz_file]
# If no file is provided, it will check if dataset exists or download it automatically

set -e  # Exit on any error

DATASET_URL="https://azurepublicdatasettraces.blob.core.windows.net/azurepublicdatasetv2/azurefunctions_dataset2019/azurefunctions-dataset2019.tar.xz"
DEFAULT_TAR_FILE="./azurefunctions-dataset2019.tar.xz"

# Function to check if dataset folders have files
check_dataset_exists() {
    local app_memory_count=$(find "./dataset/app_memory/" -name "*.csv" 2>/dev/null | wc -l)
    local function_durations_count=$(find "./dataset/function_durations/" -name "*.csv" 2>/dev/null | wc -l)
    local invocations_count=$(find "./dataset/invocations/" -name "*.csv" 2>/dev/null | wc -l)
    
    if [ "$app_memory_count" -gt 0 ] && [ "$function_durations_count" -gt 0 ] && [ "$invocations_count" -gt 0 ]; then
        return 0  # Dataset exists
    else
        return 1  # Dataset missing or incomplete
    fi
}

# Check if dataset already exists
if check_dataset_exists; then
    echo "Dataset already exists in ./dataset/ folders. Skipping download and extraction."
    echo "Summary:"
    echo "Invocations files: $(find ./dataset/invocations/ -name "*.csv" 2>/dev/null | wc -l)"
    echo "Function durations files: $(find ./dataset/function_durations/ -name "*.csv" 2>/dev/null | wc -l)"
    echo "App memory files: $(find ./dataset/app_memory/ -name "*.csv" 2>/dev/null | wc -l)"
    exit 0
fi

# Determine tar file to use
if [ $# -eq 0 ]; then
    echo "No tar file provided. Checking if default file exists..."
    if [ ! -f "$DEFAULT_TAR_FILE" ]; then
        echo "Downloading dataset from Azure..."
        echo "URL: $DATASET_URL"
        if command -v wget >/dev/null 2>&1; then
            wget -O "$DEFAULT_TAR_FILE" "$DATASET_URL"
        elif command -v curl >/dev/null 2>&1; then
            curl -L -o "$DEFAULT_TAR_FILE" "$DATASET_URL"
        else
            echo "Error: Neither wget nor curl is available for downloading!"
            echo "Please install wget or curl, or provide the tar file manually."
            exit 1
        fi
        echo "Download completed: $DEFAULT_TAR_FILE"
    fi
    TAR_FILE="$DEFAULT_TAR_FILE"
else
    TAR_FILE="$1"
fi

# Check if tar file exists
if [ ! -f "$TAR_FILE" ]; then
    echo "Error: File '$TAR_FILE' not found!"
    exit 1
fi

echo "Starting extraction and reorganization of $TAR_FILE..."

# Create target directories
mkdir -p "./dataset/invocations"
mkdir -p "./dataset/function_durations" 
mkdir -p "./dataset/app_memory"

# Create temporary directory for extraction
TEMP_DIR=./temp
rm -rf temp && mkdir -p temp
echo "Using temporary directory: $TEMP_DIR"

# Extract tar.xz file to temporary directory
echo "Extracting archive..."
tar -xJf "$TAR_FILE" -C "$TEMP_DIR"

# Function to process and move files
process_files() {
    local pattern="$1"
    local target_dir="$2"
    local prefix="$3"
    
    find "$TEMP_DIR" -name "$pattern" | while read -r file; do
        # Extract the day number (dXX) from filename
        if [[ $(basename "$file") =~ \.d([0-9]{2})\.csv$ ]]; then
            day_num="${BASH_REMATCH[1]}"
            new_name="${prefix}_2019-07-${day_num}.csv"
            
            echo "Moving $(basename "$file") -> $target_dir/$new_name"
            cp "$file" "$target_dir/$new_name"
        else
            echo "Warning: Could not extract day number from $(basename "$file")"
        fi
    done
}

echo "Processing invocations files..."
process_files "invocations_per_function_md.anon.d*.csv" "./dataset/invocations" "invocation"

echo "Processing function durations files..."
process_files "function_durations_percentiles.anon.d*.csv" "./dataset/function_durations" "function_durations"

echo "Processing app memory files..."
process_files "app_memory_percentiles.anon.d*.csv" "./dataset/app_memory" "app_memory"

# Clean up temporary directory
echo "Cleaning up temporary files..."
rm -rf "$TEMP_DIR"

echo "Extraction and reorganization complete!"
echo "Files organized in:"
echo "  ./dataset/invocations/"
echo "  ./dataset/function_durations/"
echo "  ./dataset/app_memory/"

# Show summary of processed files
echo ""
echo "Summary:"
echo "Invocations files: $(find ./dataset/invocations/ -name "*.csv" 2>/dev/null | wc -l)"
echo "Function durations files: $(find ./dataset/function_durations/ -name "*.csv" 2>/dev/null | wc -l)"
echo "App memory files: $(find ./dataset/app_memory/ -name "*.csv" 2>/dev/null | wc -l)"
