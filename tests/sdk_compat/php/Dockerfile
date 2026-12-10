FROM php:8.3-cli

RUN apt-get update && apt-get install -y --no-install-recommends \
        git \
        unzip \
        libzip-dev \
        zlib1g-dev \
        procps \
        ca-certificates \
    && docker-php-ext-install -j"$(nproc)" sockets pcntl zip \
    && CFLAGS="-O2 -g0" CXXFLAGS="-O2 -g0" MAKEFLAGS="-j$(nproc)" pecl install protobuf grpc \
    && docker-php-ext-enable protobuf grpc \
    && rm -rf /var/lib/apt/lists/* /tmp/pear

COPY --from=composer:2 /usr/bin/composer /usr/local/bin/composer
COPY --from=ghcr.io/roadrunner-server/roadrunner:2025.1.1 /usr/bin/rr /usr/local/bin/rr

RUN echo "memory_limit=512M" > /usr/local/etc/php/conf.d/99-flux-compat.ini

WORKDIR /app

COPY composer.json /app/composer.json
RUN mkdir -p /app/src && composer install --no-interaction --no-progress --prefer-dist

COPY . /app
RUN composer dump-autoload --optimize --no-interaction
