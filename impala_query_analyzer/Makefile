.PHONY: install demo test serve clean

install:
	pip install -e ".[dev]"

demo:
	bash scripts/demo.sh

test:
	python3 -m pytest -q

serve:
	PYTHONPATH=src python3 -m analyzer serve

clean:
	rm -rf data .pytest_cache
