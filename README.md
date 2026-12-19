[![npm](https://img.shields.io/npm/v/@themost%2Fpg.svg)](https://www.npmjs.com/package/@themost%2Fpg)
![GitHub top language](https://img.shields.io/github/languages/top/themost-framework/pg)
[![License](https://img.shields.io/npm/l/@themost/pg)](https://github.com/themost-framework/themost/blob/master/LICENSE)
![GitHub last commit](https://img.shields.io/github/last-commit/themost-framework/pg)
![GitHub Release Date](https://img.shields.io/github/release-date/themost-framework/pg)
[![npm](https://img.shields.io/npm/dw/@themost/query)](https://www.npmjs.com/package/@themost%2Fpg)

![MOST Web Framework Logo](https://github.com/themost-framework/common/raw/master/docs/img/themost_framework_v3_128.png)

@themost/pg
===========

Most Web Framework PostgreSQL Adapter

License: [BSD-3-Clause](https://github.com/themost-framework/pg/blob/master/LICENSE)

## Installation

    npm install @themost/pg

## Usage

Register PostgreSQL adapter on app.json as follows:

    "adapterTypes": [
            ...
            { "name":"PostgreSQL Data Adapter", "invariantName": "postgres", "type":"@themost/pg" }
            ...
        ],
    adapters: {
        "postgres": { "name":"local-db", "invariantName":"postgres", "default":true,
            "options": {
              "host":"localhost",
              "post":5432,
              "user":"user",
              "password":"password",
              "database":"db"
            }
    }
} 

## Testing

Clone project and create a `.env` file to set testing environment variables. You can copy `.env.example` as a starting point:

    cp .env.example .env

Then update the `.env` file with your PostgreSQL connection details:

    DB_HOST=localhost
    DB_PORT=5432
    DB_USER=postgres
    DB_PASSWORD=pass
    DB_NAME=test_db
    NODE_ENV=development

(*) DB_PASSWORD is optional

If you are using [Gitpod](https://www.gitpod.io/) create a `.env` file and set `DB_USER=gitpod`:

    DB_HOST=localhost
    DB_PORT=5432
    DB_USER=gitpod
    DB_NAME=test_db
    NODE_ENV=development

### Running Tests

Before running tests, execute the pretest setup command to prepare the test environment:

    npm run pretest

This will set up the necessary test database schema and initialize sample data.

Then run the tests:

    npm test

The test suite will use the database configuration from your `.env` file and create/populate the test database `test_db` with sample data needed for testing the adapter.

