# AWS Emulator has no published image; this follows its container guide. The package is downloaded
# and checked by `make tf-emulator` (build context: data/emulator, git-ignored).
FROM public.ecr.aws/amazonlinux/amazonlinux:2023-minimal
COPY aws-emulator.rpm /tmp/
# rpm and not microdnf, which cannot install a local file.
RUN rpm -i /tmp/aws-emulator.rpm && rm /tmp/aws-emulator.rpm \
  && mkdir -p /home/emulator && chown 1000:1000 /home/emulator
USER 1000
ENV HOME=/home/emulator EMULATOR_BIND_ADDRESS=0.0.0.0 EMULATOR_TELEMETRY=off
EXPOSE 9297
ENTRYPOINT ["aws-emulator"]
