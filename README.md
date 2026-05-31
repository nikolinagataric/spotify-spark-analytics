# Spotify Spark Analytics

This is a university project for analyzing a Spotify tracks dataset using **PySpark** and the **Spark DataFrame API**.

The goal of the project was to practice working with structured data in Spark: defining a schema, loading the dataset with correct data types, cleaning the data, analyzing column distributions and saving the results as JSON reports.

The project was originally made as part of a faculty assignment.

## Dataset

The project uses a Spotify tracks dataset in CSV format.

The dataset is not included in this repository because it can be large. To run the project locally, place the CSV file here:

```text
data/raw/dataset.csv
```

## What the Project Does

The script performs several steps:

```text
load CSV data
→ apply an explicit Spark schema
→ clean duplicate and missing records
→ normalize artist and text fields
→ analyze numerical and categorical column distributions
→ run several Spark DataFrame analyses
→ save results as JSON files
```

All analysis tasks are done using the **Spark DataFrame API**.

## Analyses Included

The project includes analyses such as:

* top artist collaborations and their average popularity
* breakthrough songs in less popular albums
* tempo ranges for popular genres
* relationship between explicit content and popularity
* long danceable songs compared with genre averages
* valence patterns across popularity ranges
* artist popularity consistency and genre diversity
* comparison of instrumental/acoustic tracks and vocal-heavy tracks

## Project Structure

```text
spotify-spark-analytics/
├── src/
│   └── spotify_analysis.py
├── data/
│   └── raw/
├── output/
│   └── reports/
├── README.md
├── requirements.txt
├── run_command.txt
└── .gitignore
```

## Setup

Create and activate a virtual environment:

```powershell
python -m venv .venv
.venv\Scripts\activate
```

Install dependencies:

```powershell
pip install -r requirements.txt
```

## Running the Project

Run the analysis with:

```powershell
python src/spotify_analysis.py --csv data/raw/dataset.csv --out output/reports
```

The same command is also saved in:

```text
run_command.txt
```

## Output

The generated JSON reports are saved in:

```text
output/reports/
```

Some example output files are:

```text
00_shema_podataka.json
01_distribucija_numericke.json
02_distribucija_kategorijske.json
01_kolaboracije_top10.json
02_breakthrough_lista.json
03_tempo_sweetspot_pivot.json
04_korelacija_eksplicitnost.json
```

## Technologies Used

* Python
* PySpark
* Spark DataFrame API
* JSON

## Notes

This is a data analysis project, not a web application or a machine learning project.

The main focus is on using Spark for structured data processing, grouped statistics, column distribution analysis and saving analytical results in JSON format.

Raw data and generated reports are ignored by Git.
