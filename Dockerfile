FROM node:20-alpine
WORKDIR /app
COPY package.json ./
COPY app.js config.example.json ./
COPY lib ./lib
COPY public ./public
ENV NODE_ENV=production
EXPOSE 3000
CMD ["node", "app.js"]
