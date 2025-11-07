FROM node:18-alpine
WORKDIR /app
COPY package.json package-lock.json* ./
RUN npm install --only=production
COPY src ./src
ENV NODE_ENV=production
EXPOSE 8081
CMD ["node", "src/index.js"]