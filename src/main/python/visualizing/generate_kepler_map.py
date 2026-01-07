import os
import pandas as pd
from keplergl import KeplerGl
from deltalake import DeltaTable

def get_storage_options():
    """
    Returns storage options for MinIO/S3 connection.
    Adjusting for local Docker environment typically running on localhost:9000
    """
    return {
        "AWS_ACCESS_KEY_ID": "minioadmin",
        "AWS_SECRET_ACCESS_KEY": "minioadmin",
        "AWS_ENDPOINT_URL": "http://localhost:9000",
        "AWS_REGION": "us-east-1",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
        "AWS_ALLOW_HTTP": "true",
    }

def read_delta_table(s3_path: str):
    """
    Reads a Delta table from S3/MinIO into a Pandas DataFrame using deltalake.
    """
    print(f"Reading Delta table from {s3_path}...")
    try:
        dt = DeltaTable(s3_path, storage_options=get_storage_options())
        return dt.to_pandas()
    except Exception as e:
        print(f"Error reading {s3_path}: {e}")
        return pd.DataFrame()

def generate_map(rendezvous_df: pd.DataFrame, gaps_df: pd.DataFrame, output_file="kepler_map.html"):
    """
    Generates a Kepler.gl map with layers for Rendezvous and Gaps.
    """
    if rendezvous_df.empty and gaps_df.empty:
        print("No data to visualize.")
        return

    # Initialize KeplerGl
    map_1 = KeplerGl(height=800)

    # Add data
    if not rendezvous_df.empty:
        # SAFETY LIMIT: Large points(suppose in millions) will crash any browser map.
        # We sample it down to a manageable size (e.g., 100,000) for visualization.
        limit = 100000
        if len(rendezvous_df) > limit:
            print(f"⚠️ Warning: {len(rendezvous_df)} events is too many for browser visualization.")
            print(f"Sampling down to {limit} representative events...")
            df_to_add = rendezvous_df.sample(n=limit, random_state=42)
        else:
            df_to_add = rendezvous_df

        print(f"Adding {len(df_to_add)} rendezvous events to map.")
        map_1.add_data(data=df_to_add, name="Potential Rendezvous")

    if not gaps_df.empty:
        print(f"Adding {len(gaps_df)} gaps to map.")
        map_1.add_data(data=gaps_df, name="Dark Gaps")

    # Save to HTML
    print(f"Saving map to {output_file}...")
    map_1.save_to_html(file_name=output_file)
    print("Done!")

def main():
    print("Starting Operation Dark Water Visualization...")
    
    # Define S3 paths (must match Scala job outputs)
    # Note: 's3a://' is for Spark/Hadoop. 's3://' is standard for boto/deltalake.
    # We replace s3a:// with s3:// for compatibility.
    rendezvous_path = "s3://darkwater-gold/potential_rendezvous"
    gaps_path = "s3://darkwater-gold/gaps"

    # Read Data
    rendezvous_df = read_delta_table(rendezvous_path)
    gaps_df = read_delta_table(gaps_path)

    # Generate Map
    generate_map(rendezvous_df, gaps_df)

if __name__ == "__main__":
    main()
