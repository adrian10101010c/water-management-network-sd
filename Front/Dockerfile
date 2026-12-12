FROM node:22-alpine
WORKDIR /app
COPY package.json server.js index.html style.css app.js ./
USER node
EXPOSE 3000
CMD ["node", "server.js"]
