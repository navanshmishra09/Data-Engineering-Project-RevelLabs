from setuptools import setup

setup(
    name='pdf_etl_pipeline',
    version='0.1',
    install_requires=['apache-beam[gcp]', 'tabula-py==2.7.0', 'pandas'],
    packages=[''],
)