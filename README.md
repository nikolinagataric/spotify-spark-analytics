# Spotify Spark Analytics

This is a university data analysis project built with PySpark and the Spark DataFrame API. The project analyzes a Spotify tracks dataset, validates the loaded data, generates column distribution reports, and performs several music popularity analyses.

## Project Goal

The goal of this project was to practice working with larger structured datasets using the Spark DataFrame API, including explicit schema definition, data validation, and generating JSON-based analytical reports. The focus is on leveraging Spark for distributed data processing and transformation, rather than building a production system.

## Dataset

The dataset is not included in the repository due to its size. To run the project, you need to:

1. Obtain the Spotify tracks dataset (e.g., from Kaggle or another source)
2. Place the CSV file at: `data/raw/dataset.csv`

The expected CSV should contain columns like:
- track_id, artists, album_name, track_name
- popularity, duration_ms, explicit
- Audio features: danceability, energy, loudness, speechiness, acousticness, instrumentalness, liveness, valence, tempo
- Other: key, mode, time_signature, track_genre

## What the Project Does

The analysis pipeline:

- **Defines an explicit Spark schema** to ensure type safety and handle missing values gracefully
- **Loads and validates** Spotify track data from CSV with correct column types
- **Cleans duplicate and missing records** and normalizes artist names and text fields
- **Generates JSON reports** with numerical and categorical column distributions
- **Performs several analytical transformations** using Spark DataFrame operations and aggregations

## Analyses Included

The project includes eight analytical tasks:

1. **Top artist collaborations** - identifies the most frequent artist pairs and how collaboration impacts average popularity
2. **Breakthrough songs** - finds tracks with high popularity in otherwise low-performing albums
3. **Tempo sweet spots** - analyzes optimal BPM ranges for top 5 genres
4. **Explicit content correlation** - explores the relationship between explicit content flags and popularity by genre
5. **Long danceable songs** - lists top 10 longest songs with high danceability and compares to genre average
6. **Valence patterns** - examines how valence (positivity) varies by popularity range and explicit flag
7. **Artist consistency** - identifies artists with stable popularity patterns and high genre diversity
8. **Instrumental vs vocal** - compares average popularity between instrumental/acoustic and vocal-heavy tracks

## Project Structure

```
spotify-spark-analytics/
├── src/
│   └── spotify_analysis.py        # Main analysis script
├── data/
│   └── raw/                       # Place your dataset.csv here
├── output/
│   └── reports/                   # JSON reports generated here
├── README.md                      # This file
├── requirements.txt               # Dependencies
├── .gitignore                     # Git ignore rules
└── run_command.txt                # Example command
```

## Setup

1. **Clone the repository** (if using git)
   ```bash
   git clone <repository-url>
   cd spotify-spark-analytics
   ```

2. **Create a Python virtual environment** (optional but recommended)
   ```bash
   python -m venv .venv
   .venv\Scripts\activate          # On Windows
   # or: source .venv/bin/activate  # On macOS/Linux
   ```

3. **Install dependencies**
   ```bash
   pip install -r requirements.txt
   ```

4. **Place your dataset**
   - Add your Spotify CSV file to `data/raw/dataset.csv`

## Running the Project

Run the analysis with default paths:
```bash
python src/spotify_analysis.py --csv data/raw/dataset.csv --out output/reports
```

Or use custom paths:
```bash
python src/spotify_analysis.py --csv <path-to-csv> --out <output-dir>
```

View available options:
```bash
python src/spotify_analysis.py --help
```

The script will:
- Log the number of rows before and after cleaning
- Generate multiple JSON reports
- Print the output directory path when finished

## Outputs

All analytical results are saved as JSON files in the output directory. Example output files:

- `00_shema_podataka.json` - Schema definition and data types
- `01_distribucija_numericke.json` - Statistics (min, max, mean, stddev) for numeric columns
- `02_distribucija_kategorijske.json` - Distinct value counts for categorical columns
- `01_kolaboracije_top10.json` - Top 10 artist collaborations
- `02_breakthrough_lista.json` - Breakthrough songs with high popularity in low-performing albums
- `02_breakthrough_razlike.json` - Energy/danceability/valence differences for breakthrough songs
- `03_tempo_sweetspot_pivot.json` - Average popularity by tempo range for top 5 genres
- `04_korelacija_eksplicitnost.json` - Pearson correlation between explicit content and popularity by genre
- `05_duge_plesne_top10.json` - Top 10 longest danceable songs
- `06_valenca_po_popularnosti.json` - Average valence by popularity range and explicit flag
- `07_najdosljedniji_umjetnici.json` - Most consistent artists (lowest popularity variance)
- `08_instrumentalno_vs_vokalno.json` - Popularity comparison between instrumental and vocal tracks

## Technologies

- **PySpark** - Distributed data processing framework
- **Spark DataFrame API** - Structured data manipulation
- **Python** - Programming language
- **JSON** - Output format for reports
- **Argparse** - Command-line argument parsing

## Notes

This project was originally developed as a university assignment. The focus is on Spark-based data analysis and structured reporting rather than building a web application or machine learning model. All analyses use the Spark DataFrame API for consistency and to leverage distributed computing capabilities.

The code is designed to be readable and maintainable for educational purposes, with clear function separation and comments in Serbian (the original project language) and English (for documentation).

## Author

University project for data analysis with PySpark.
