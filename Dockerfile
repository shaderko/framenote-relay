FROM node:22-alpine

WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci --only=production

COPY server.js .

EXPOSE 3780

ENV PORT=3780 \
    HOST=0.0.0.0

CMD ["node", "server.js"]
