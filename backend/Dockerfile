# One image, three roles: API (default), worker, migrator (selected by command).
FROM node:22-alpine AS build
WORKDIR /app
COPY package.json package-lock.json ./
# No install scripts are needed to compile; --omit=optional skips embedded-postgres binaries (local tests only).
RUN npm ci --omit=optional --ignore-scripts
COPY tsconfig.json tsconfig.build.json ./
COPY src ./src
RUN npm run build

FROM node:22-alpine AS deps
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev --ignore-scripts

FROM node:22-alpine
ENV NODE_ENV=production
WORKDIR /app
COPY --from=deps /app/node_modules ./node_modules
COPY --from=build /app/dist ./dist
COPY package.json ./
USER node
EXPOSE 4000
CMD ["node", "dist/main.js"]
