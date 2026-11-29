FROM node:22-bookworm-slim
WORKDIR /app
RUN corepack enable
COPY package.json ./
RUN pnpm install
COPY . .
EXPOSE 9741
CMD ["pnpm", "dev"]
