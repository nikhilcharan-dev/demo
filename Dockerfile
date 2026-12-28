FROM node:24-bookworm-slim
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev --no-audit --no-fund
COPY src ./src
COPY sim ./sim
COPY scripts ./scripts
USER node
CMD ["node", "src/main.js"]
