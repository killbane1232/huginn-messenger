PYTHON ?= python3

.PHONY: all install test build
all: build

install:
	$(PYTHON) -m pip install -e '.[test]'

test:
	$(PYTHON) -m pytest -q

build:
	$(PYTHON) -m build
