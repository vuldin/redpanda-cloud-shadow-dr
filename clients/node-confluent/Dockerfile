# node:20 (full) has the build toolchain in case the librdkafka-backed package
# falls back to building from source; prebuilt binaries are used when available.
FROM node:20
WORKDIR /app
COPY package.json .
RUN npm install --omit=dev
COPY index.js .
ENTRYPOINT ["node", "index.js"]
