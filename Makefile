SHELL := /bin/bash

VENV ?= .venv
PYTHON ?= python3
VENV_PYTHON := $(VENV)/bin/python

.PHONY: help setup check tree docs-check

help:
	@printf 'BeanStream Orchestrated ELT\n'
	@printf '\n'
	@printf 'Targets:\n'
	@printf '  make setup        Create $(VENV) and install requirements.txt\n'
	@printf '  make check        Run scripts/check_env.sh preflight\n'
	@printf '  make tree         Show the project tree (depth 2)\n'
	@printf '  make docs-check   Run the CV project docs validator\n'

setup:
	@if [ ! -x "$(VENV_PYTHON)" ]; then \
		echo "Creating virtual environment: $(VENV)"; \
		$(PYTHON) -m venv "$(VENV)"; \
	fi
	@$(VENV_PYTHON) -m pip install --upgrade pip
	@$(VENV_PYTHON) -m pip install -r requirements.txt
	@printf '\nDependencies installed in %s.\n' "$(VENV)"
	@printf 'Activate with: source %s/bin/activate\n' "$(VENV)"

check:
	bash scripts/check_env.sh

tree:
	@find . -maxdepth 2 -not -path './.git' -not -path './.git/*' | sort

docs-check:
	python3 "$$HOME/projects/CV/tools/check_project_docs.py" .
