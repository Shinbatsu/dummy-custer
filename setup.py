from setuptools import setup
from os import path

here = path.abspath(path.dirname(__file__))

with open(path.join(here, 'README.md')) as f:
    long_description = f.read()

setup(
    name="cluster",
    version="1.0.0",
    description='Claster calculation framework',
    long_description=long_description,
    url='https://github.com/Shinbatsu/dummy-cluster',
    author='Shinbatsu',
    author_email='shinbatsu@gmail.com',
    license='MIT',
    keywords='',
    packages=["cluster"]
    )
