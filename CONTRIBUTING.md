# Contributing to Microsoft Fabric Commerce Analytics

First off, thank you for considering contributing to this repository! It's people like you that make the open-source community such an amazing place to learn, inspire, and create.

## How Can I Contribute?

### Reporting Bugs
*   Check the existing **Issues** to see if the bug has already been reported.
*   If not, open a new Issue. Clearly describe the problem, include the steps to reproduce it, and specify the Microsoft Fabric environment (e.g., Fabric Runtime version).

### Suggesting Enhancements
*   Open a new Issue with the `enhancement` tag.
*   Explain why the enhancement would be useful and how it fits into the existing Medallion Architecture.

### Pull Requests
1. Fork the repo and create your branch from `main`.
2. Make your changes. If you've added code that should be tested, add tests (see `tests/` directory).
3. Ensure the test suite passes locally (see "Development Setup" below).
4. Issue the PR with a clear title and description. Reference any relevant Issues.

## Development Setup

Since this is a Microsoft Fabric project, development can be done in two ways:

### 1. Local Development (for code and tests)
If you are modifying the PySpark transformations, Data Quality rules, or the CI pipeline:
1. Clone the repository.
2. Install the requirements:
   ```bash
   pip install -r requirements.txt
