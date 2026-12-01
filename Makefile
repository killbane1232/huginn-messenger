PYTHON ?= python3
.PHONY: all install test build
all: build
install:
	$(PYTHON) -m pip install -e './reticulum[test]'
test:
	$(PYTHON) -m pytest -q reticulum/tests
build:
	$(PYTHON) reticulum/scripts/check_release.py
	$(PYTHON) -m build reticulum --outdir dist
