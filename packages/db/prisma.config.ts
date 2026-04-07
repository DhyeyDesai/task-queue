import "dotenv/config";
import dotenv from 'dotenv';
import { defineConfig, env } from '@prisma/config';
import path from "path";

dotenv.config({ path: path.resolve(__dirname, '.env') }); // adjust path to your .env

export default defineConfig({
    datasource: {
        url: env("DATABASE_URL"),
    },
});
