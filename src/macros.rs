#[macro_export]
macro_rules! delegate_asyncbufread {
    ($strct:ident, $field:ident) => {
        impl ::tokio::io::AsyncRead for $strct {
            fn poll_read(
                self: ::std::pin::Pin<&mut Self>,
                cx: &mut ::std::task::Context<'_>,
                buf: &mut ::tokio::io::ReadBuf<'_>,
            ) -> ::std::task::Poll<::std::io::Result<()>> {
                self.project().$field.as_mut().poll_read(cx, buf)
            }
        }

        impl ::tokio::io::AsyncBufRead for $strct {
            fn poll_fill_buf<'a>(
                self: ::std::pin::Pin<&'a mut Self>,
                cx: &mut ::std::task::Context<'_>,
            ) -> ::std::task::Poll<::std::io::Result<&'a [u8]>> {
                self.project().$field.poll_fill_buf(cx)
            }

            fn consume(self: ::std::pin::Pin<&mut Self>, amt: usize) {
                self.project().$field.as_mut().consume(amt)
            }
        }
    };
    ($strct:ident, $field:ident, $cursor:ident) => {
        impl ::tokio::io::AsyncRead for $strct {
            fn poll_read(
                self: ::std::pin::Pin<&mut Self>,
                cx: &mut ::std::task::Context<'_>,
                buf: &mut ::tokio::io::ReadBuf<'_>,
            ) -> ::std::task::Poll<::std::io::Result<()>> {
                self.project().$field.as_mut().poll_read(cx, buf)
            }
        }

        impl ::tokio::io::AsyncBufRead for $strct {
            fn poll_fill_buf<'a>(
                self: ::std::pin::Pin<&'a mut Self>,
                cx: &mut ::std::task::Context<'_>,
            ) -> ::std::task::Poll<::std::io::Result<&'a [u8]>> {
                self.project().$field.poll_fill_buf(cx)
            }

            fn consume(self: ::std::pin::Pin<&mut Self>, amt: usize) {
                let mut this = self.project();
                *this.$cursor += amt as u64;
                this.$field.as_mut().consume(amt)
            }
        }
    };
}

#[macro_export]
macro_rules! delegate_asyncseek {
    ($strct:ident, $field:ident) => {
        impl ::tokio::io::AsyncSeek for $strct {
            fn start_seek(
                mut self: ::std::pin::Pin<&mut Self>,
                position: std::io::SeekFrom,
            ) -> ::std::io::Result<()> {
                self.project().$field.as_mut().start_seek(position)
            }

            fn poll_complete(
                self: ::std::pin::Pin<&mut Self>,
                cx: &mut ::std::task::Context<'_>,
            ) -> ::std::task::Poll<::std::io::Result<u64>> {
                self.project().$field.as_mut().poll_complete(cx)
            }
        }
    };
    ($strct:ident, $field:ident, $cursor:ident) => {
        impl ::tokio::io::AsyncSeek for $strct {
            fn start_seek(
                self: ::std::pin::Pin<&mut Self>,
                position: std::io::SeekFrom,
            ) -> ::std::io::Result<()> {
                self.project().$field.as_mut().start_seek(position)
            }

            fn poll_complete(
                mut self: ::std::pin::Pin<&mut Self>,
                cx: &mut ::std::task::Context<'_>,
            ) -> ::std::task::Poll<::std::io::Result<u64>> {
                use ::futures_util::ready;
                match ready!(self.as_mut().project().$field.as_mut().poll_complete(cx)) {
                    Ok(pos) => {
                        self.$cursor += pos;
                        ::std::task::Poll::Ready(Ok(pos))
                    }
                    Err(e) => ::std::task::Poll::Ready(Err(e)),
                }
            }
        }
    };
}
