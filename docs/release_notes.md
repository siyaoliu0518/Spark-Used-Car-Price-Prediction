# Packaging notes

- Core Python source and reference text artifacts were copied byte-for-byte from the supplied archive; SHA-256 matched the recorded checksum.
- Replaced the machine-specific launcher with an environment-configurable Bash launcher; the original algorithm and its historical Windows docstring were left unchanged.
- Excluded all raw data, prediction CSVs and screenshots (screenshots have not been reviewed for public disclosure). No external dataset link or license was assumed.
- Historical text records retain generic VM username and local filesystem paths. Review them before public publication.
- Static checks only: Python syntax, Bash syntax, JSON parsing and source checksum. No Spark/HDFS runtime validation performed on the new launcher.

## README update

Added bilingual README files and four charts generated from the original summary and all validation predictions; added a new architecture SVG. Raw prediction data and previous PPT images are not bundled. No new Spark run was performed.
