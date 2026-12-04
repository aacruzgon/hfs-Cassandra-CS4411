# ruby:3.3.6, pinned by digest (multi-arch index) as the workflow pins actions by SHA.
FROM ruby:3.3.6@sha256:347edd0c70ee08d87de9f01b99de2f14a64cedb5d1bfb38457dfe8cd0bf113c5

ENV INSTALL_PATH=/opt/inferno/
ENV APP_ENV=production
RUN mkdir -p $INSTALL_PATH

WORKDIR $INSTALL_PATH

ADD lib/hfs_cassandra_test_kit/version.rb $INSTALL_PATH/lib/hfs_cassandra_test_kit/version.rb
ADD *.gemspec $INSTALL_PATH
ADD Gemfile* $INSTALL_PATH
# The bundler Gemfile.lock was written with (BUNDLED WITH 4.0.7).
RUN gem install bundler -v 4.0.7
# The below RUN line is commented out for development purposes, because any change to the
# required gems will break the dockerfile build process.
# If you want to run in Deploy mode, just run `bundle install` locally to update
# Gemfile.lock, and uncomment the following line.
# RUN bundle config set --local deployment 'true'
# frozen: install exactly Gemfile.lock, and fail if the Gemfile disagrees with it.
RUN bundle config set --local frozen true && bundle install

ADD . $INSTALL_PATH
# data/ is in .dockerignore. inferno execute keeps its SQLite file there, so
# the image carries a migrated, empty database and every headless run starts
# from it. The UI mounts ./data over it instead (setup.sh migrates that one).
RUN mkdir -p $INSTALL_PATH/data && bundle exec inferno migrate

EXPOSE 4567
CMD ["bundle", "exec", "puma"]
