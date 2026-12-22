FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG SERVICE
RUN CGO_ENABLED=0 go build -trimpath -o /out/app ./cmd/${SERVICE}

FROM alpine:3.22
# A new volume takes the owner of the directory it is mounted on.
RUN adduser -D -u 10001 app && mkdir /data && chown app /data
USER app
COPY --from=build /out/app /usr/local/bin/app
ENTRYPOINT ["app"]
