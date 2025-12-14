# IMDB Big Data Processing Project

**Course**: Big Data Processing and Applications  
**Institution**: ECE Paris  
**Date**: December 2025
**Authors**: Nicolas LAINE, Quentin RICHARD, Barnabe NATUREL

## Project Overview

This project performs big data analysis on IMDB datasets using Apache Spark (PySpark) and implements stream processing to track Wikipedia edit events for selected IMDB entities using Spark Structured Streaming.

### Features

1. **Batch Processing**: Analysis of IMDB datasets to answer questions about people, movies, genres, and ratings
2. **Stream Processing**: Real-time tracking of Wikipedia edit events for selected IMDB entities
3. **Docker Environment**: Fully containerized setup for reproducibility

---

## Quick Start

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running
- At least 8GB of RAM available for Docker
- ~5GB of disk space for IMDB datasets and Docker images

### Running the Project

1. **Clone/Download the repository** and navigate to the project directory

2. **Build and start the Docker container**:
   ```bash
   docker-compose up --build
   ```

3. **Access Jupyter Lab** at: http://localhost:8888

4. **Run the notebooks** in order:
   - `notebooks/01_batch_analysis.ipynb` - IMDB data analysis
   - `notebooks/02_stream_processing.ipynb` - Wikipedia event streaming

5. **Stop the container** when done:
   ```bash
   docker-compose down
   ```

---

## Project Structure

```
Project/
├── docker-compose.yml          # Docker services configuration
├── Dockerfile                  # Custom Spark + Jupyter image
├── requirements.txt            # Python dependencies
├── README.md                   # This file
├── notebooks/
│   ├── 01_batch_analysis.ipynb     # IMDB batch processing (Q2-14)
│   └── 02_stream_processing.ipynb  # Wikimedia event streaming
├── src/                        # Additional source files
├── Datasets/                   # IMDB data files (TSV format)
│   ├── name.basics.tsv
│   ├── title.basics.tsv
│   ├── title.ratings.tsv
│   ├── title.crew.tsv
│   ├── title.akas.tsv
│   ├── title.episode.tsv
│   └── title.principals.tsv
├── output/
│   ├── metrics/                # Streaming metrics (Parquet)
│   ├── alerts/                 # Alert events (JSON)
│   └── stream_input/           # Raw stream events
└── Corpus/                     # Course materials
```

---

## Datasets

The IMDB datasets are available at: https://datasets.imdbws.com/

### Required Datasets

| File | Description |
|------|-------------|
| `name.basics.tsv` | People information (names, birth/death years, professions) |
| `title.basics.tsv` | Title information (movies, shows, shorts, etc.) |
| `title.ratings.tsv` | User ratings and vote counts |
| `title.crew.tsv` | Director and writer information |
| `title.akas.tsv` | Alternate titles by region |

### Data Format Notes

- All files are **Tab-Separated Values (TSV)**
- Null values are represented as `\N`
- The notebooks load these automatically using PySpark

---

## Part 1: Batch Analysis (Questions 2-14)

The `01_batch_analysis.ipynb` notebook answers all project questions:

| Question | Description |
|----------|-------------|
| Q2 | Total number of people in the dataset |
| Q3 | Earliest year of birth |
| Q4 | Years since the earliest birth |
| Q5-6 | Birth date verification with reasoning |
| Q7 | Most recent year of birth |
| Q8 | Percentage without birth date |
| Q9 | Length of longest "short" after 1900 |
| Q10 | Length of shortest "movie" after 1900 |
| Q11 | List of all genres |
| Q12 | Highest rated comedy movie |
| Q13 | Director of the top comedy |
| Q14 | Alternate titles for the top comedy |

### Technologies Used

- **Apache Spark** (PySpark) for distributed data processing
- **Spark SQL & DataFrames** for structured data manipulation
- **Jupyter Notebooks** for interactive analysis

---

## Part 2: Stream Processing

The `02_stream_processing.ipynb` notebook implements real-time event tracking:

### Tracked Entities

The notebook tracks both **specific IMDB entities** and **broader keywords** to capture more events:

| Entity/Keyword | Type | Description |
|----------------|------|-------------|
| Christopher Nolan | Director | Specific director page |
| The Dark Knight | Movie | Specific movie page |
| Quentin Tarantino | Director | Specific director page |
| Leonardo DiCaprio | Actor | Specific actor page |
| Science fiction | Genre | Genre-related pages |
| film | Movie | Any page containing "film" |
| actor / actress | Person | Profession-related pages |
| TV series | Show | Television-related pages |
| Netflix / HBO | Streaming | Streaming platform pages |

**Note**: Broader keywords use case-insensitive matching to capture more events during the collection window.

### Metrics Collected

1. **Entity Edit Counts**: Number of edits per tracked entity with unique user counts
2. **User Activity**: Most active users and which entities they edited
3. **Edit Type Distribution**: Types of edits (new, edit, log) with average size changes

### Sample Data Fallback

If no real events are captured during the collection window (or fewer than 5), the notebook can automatically generate sample events for demonstration purposes. This is controlled by:

```python
GENERATE_SAMPLE_DATA = True   # Enable/disable sample data generation
SAMPLE_EVENT_COUNT = 20       # Number of sample events to generate
```

### Alert System

Events matching certain criteria are routed to separate storage:

| Alert Type | Criteria | Storage |
|------------|----------|---------|
| Bot Edits | Edits made by automated bots | `output/alerts/bot_alerts/` |
| Large Edits | Content changes > 1000 characters | `output/alerts/large_edits/` |

### Output Structure

```
output/
├── stream_input/           # Raw event JSON files
├── metrics/
│   ├── entity_counts/      # Parquet - edits per entity
│   ├── user_activity/      # Parquet - user statistics
│   └── edit_types/         # Parquet - edit type distribution
└── alerts/
    ├── bot_alerts/         # JSON - bot edit alerts
    └── large_edits/        # JSON - large edit alerts
```

---

## Docker Environment

### Building the Image

```bash
docker-compose build
```

### Starting the Container

```bash
docker-compose up
```

### Accessing Services

| Service | URL | Description |
|---------|-----|-------------|
| Jupyter Lab | http://localhost:8888 | Main notebook interface |
| Spark UI | http://localhost:4040 | Spark job monitoring (when running) |

### Stopping the Container

```bash
docker-compose down
```

### Resource Configuration

The Docker container is configured with:
- **Spark Driver Memory**: 4GB
- **Spark Executor Memory**: 4GB
- **Shuffle Partitions**: 8 (for local processing)

Adjust in `docker-compose.yml` if needed:
```yaml
environment:
  - SPARK_DRIVER_MEMORY=4g
  - SPARK_EXECUTOR_MEMORY=4g
```

---

## Troubleshooting

### Common Issues

1. **Docker not starting**
   - Ensure Docker Desktop is running
   - Check available memory (need at least 8GB total RAM)

2. **Jupyter not accessible**
   - Wait 30-60 seconds after `docker-compose up`
   - Check if port 8888 is available: `netstat -an | findstr 8888`

3. **Out of memory errors**
   - Reduce `SPARK_DRIVER_MEMORY` in docker-compose.yml
   - Close other applications to free RAM

4. **Dataset loading errors**
   - Ensure all TSV files are in the `Datasets/` directory
   - Check files aren't corrupted (should be ~1GB+ each)

5. **No streaming events collected**
   - The notebook includes a **sample data fallback** that automatically generates demo events
   - Set `GENERATE_SAMPLE_DATA = True` in the notebook (enabled by default)
   - If you want only real events: increase `COLLECTION_DURATION` or use broader keywords
   - Check internet connectivity if real events are desired

---

## Technologies

| Technology | Version | Purpose |
|------------|---------|---------|
| Apache Spark | 3.x | Distributed data processing |
| PySpark | 3.x | Python API for Spark |
| Jupyter Lab | Latest | Interactive notebooks |
| Docker | 20.x+ | Containerization |
| Python | 3.10+ | Programming language |

### Python Packages

- `pyspark` - Spark Python API
- `sseclient-py` - Server-Sent Events client
- `requests` - HTTP library
- `pandas` - Data manipulation
- `matplotlib` / `seaborn` - Visualization

---

## Authors

Nicolas LAINE

Barnabe NATUREL

Quentin RICHARD

---

## License

This project is for educational purposes as part of the Big Data Processing course at ECE Paris.

---

## Acknowledgments

- IMDB for providing the datasets
- Wikimedia Foundation for the EventStreams API
- Apache Spark community

