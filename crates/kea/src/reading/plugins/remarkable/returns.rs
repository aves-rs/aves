use rmapi::files::page::{Bounds, Color, DeviceModel, EncodedStroke, Over, Page, PageGeometry, Rectangle, Transform};
use rmapi::files::{DocumentContent, FileName, FileRole, PageHighlights, PageIdSeed};
use rmapi::{BodyKind, ItemId, PageId};

use super::super::ReturnError;
use super::RemarkableClient;
use super::compose::{self, Mark, PageMarks, PagePoint};
use crate::reading::types::RemoteDocumentId;

const MAX_BODY: u64 = 64 * 1024 * 1024;
const MAX_INK_PAGE: u64 = 16 * 1024 * 1024;
const MAX_INK: u64 = 64 * 1024 * 1024;

fn unavailable() -> ReturnError {
    ReturnError::Unavailable
}
fn lost() -> ReturnError {
    ReturnError::MarksNotReproduced
}

#[derive(Default)]
struct Budget {
    ink: u64,
}

impl Budget {
    fn ink(&mut self, size: u64) -> Result<(), ReturnError> {
        if size > MAX_INK_PAGE {
            return Err(lost());
        }
        self.ink = self
            .ink
            .checked_add(size)
            .filter(|n| *n <= MAX_INK)
            .ok_or_else(lost)?;
        Ok(())
    }
}

fn rgb(color: Color, rgba: Option<u32>) -> Result<[u8; 3], ReturnError> {
    if matches!(color, Color::Other(_)) {
        return Err(lost());
    }
    let value = if matches!(color, Color::Highlight) {
        rgba.map_or_else(|| color.display_rgb(), |rgba| rgba & 0x00ff_ffff)
    } else {
        color.display_rgb()
    };
    Ok([(value >> 16) as u8, (value >> 8) as u8, value as u8])
}

fn mapped(bounds: Bounds, rgb: [u8; 3]) -> Mark {
    Mark::Highlight {
        x: bounds.min_x,
        y: bounds.min_y,
        width: bounds.max_x - bounds.min_x,
        height: bounds.max_y - bounds.min_y,
        rgb,
    }
}

fn visible_stroke(stroke: &EncodedStroke<'_>) -> bool {
    !stroke.points.is_empty() && stroke.pen.tool().is_none_or(|tool| !tool.is_eraser())
}

fn known_page(content: &DocumentContent, order: &[PageId], page: PageId) -> bool {
    order.contains(&page)
        || content.page_list().is_some_and(|list| {
            list.pages
                .iter()
                .any(|entry| entry.id == page && entry.deleted.is_some())
        })
}

fn count_page(page: &Page) -> Result<(), ReturnError> {
    if page.damage().is_some() || (page.is_read_only() && page.legacy().is_none()) {
        return Err(lost());
    }
    if page.text().is_some_and(|text| !text.is_empty()) {
        return Err(lost());
    }
    for layer in page.layers().filter(|layer| layer.is_visible()) {
        for stroke in layer.strokes() {
            let stroke = stroke.stroke();
            stroke.pen.tool().ok_or_else(lost)?;
        }
        for highlight in layer.highlights() {
            let highlight = highlight.highlight();
            if highlight.rectangles.is_empty() && !highlight.text.is_empty() {
                return Err(lost());
            }
        }
    }
    Ok(())
}

fn convert_page(page: &Page, frame: &Transform, marks: &mut Vec<Mark>) -> Result<(), ReturnError> {
    for layer in page.layers().filter(|layer| layer.is_visible()) {
        for item in layer.strokes() {
            let stroke = item.stroke();
            let tool = stroke.pen.tool().ok_or_else(lost)?;
            if !visible_stroke(&stroke) {
                continue;
            }
            let color = rgb(stroke.color, stroke.color_rgba)?;
            let points = item
                .points()
                .map(|p| {
                    let (x, y) = frame.point(p.x, p.y);
                    PagePoint {
                        x,
                        y,
                        width: frame.width(p.width * stroke.thickness_scale as f32),
                    }
                })
                .collect();
            marks.push(Mark::Stroke {
                points,
                rgb: color,
                highlighter: tool.is_highlighter(),
            });
        }
        for item in layer.highlights() {
            let highlight = item.highlight();
            let color = rgb(highlight.color, highlight.color_rgba)?;
            for rect in &highlight.rectangles {
                marks.push(mapped(frame.rectangle(rect), color));
            }
        }
    }
    Ok(())
}

fn source_page(content: &DocumentContent, id: PageId, index: usize) -> Option<usize> {
    if let Some(list) = content.page_list() {
        let page = list.pages.iter().find(|entry| entry.id == id)?;
        return usize::try_from(page.redir.as_ref()?.value.as_i64()?).ok();
    }
    match content.redirection_page_map() {
        Some(mut map) => usize::try_from(map.nth(index)??).ok(),
        None => Some(index),
    }
}

pub(super) async fn return_document(client: &RemarkableClient, id: &RemoteDocumentId) -> Result<Vec<u8>, ReturnError> {
    let id = ItemId::parse(&id.0).map_err(|_| unavailable())?;
    let item = client
        .list_refs()
        .await
        .map_err(|_| unavailable())?
        .find(|item| item.id() == id)
        .ok_or_else(unavailable)?;
    let document = client.check_kind(item).await.map_err(|_| unavailable())?;
    // These raw reads expose declared sizes before parsing; no raw writes are used.
    let index = client
        .raw()
        .item_index(document)
        .await
        .map_err(|_| unavailable())?;
    let content_file = index.role(FileRole::Content).ok_or_else(unavailable)?;
    if content_file.size > MAX_INK_PAGE {
        return Err(lost());
    }
    let bytes = client
        .raw()
        .blob(content_file)
        .await
        .map_err(|_| unavailable())?;
    if bytes.len() as u64 > MAX_INK_PAGE {
        return Err(lost());
    }
    let content = DocumentContent::parse(&bytes, 0, PageIdSeed::random()).map_err(|_| lost())?;
    let order: Vec<_> = content.page_order().collect();
    for file in index.files() {
        if let FileName::Page(page) | FileName::Highlights(page) = &file.name
            && !known_page(&content, &order, *page)
        {
            return Err(lost());
        }
    }
    let body = index
        .role(FileRole::Body(BodyKind::Pdf))
        .ok_or_else(unavailable)?;
    if body.size > MAX_BODY {
        return Err(lost());
    }
    let (_, source) = client
        .body(document, Some(BodyKind::Pdf))
        .await
        .map_err(|_| unavailable())?;
    if source.len() as u64 > MAX_BODY || source.len() as u64 > body.size {
        return Err(lost());
    }
    let input = source.clone();
    let sizes = tokio::task::spawn_blocking(move || compose::page_sizes(&input))
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| lost())?;
    let mut budget = Budget::default();
    let mut pages = Vec::new();
    for (position, page_id) in order.into_iter().enumerate() {
        let ink = index.get(&FileName::Page(page_id));
        let highlights = index.get(&FileName::Highlights(page_id));
        if ink.is_none() && highlights.is_none() {
            continue;
        }
        let page = if let Some(file) = ink {
            budget.ink(file.size)?;
            let bytes = client.raw().blob(file).await.map_err(|_| unavailable())?;
            if bytes.len() as u64 > file.size || bytes.len() as u64 > MAX_INK_PAGE {
                return Err(lost());
            }
            let page = Page::read(&bytes).map_err(|_| lost())?;
            count_page(&page)?;
            Some(page)
        } else {
            None
        };
        let highlights = if let Some(file) = highlights {
            if file.size > MAX_INK_PAGE {
                return Err(lost());
            }
            let bytes = client.raw().blob(file).await.map_err(|_| unavailable())?;
            if bytes.len() as u64 > file.size || bytes.len() as u64 > MAX_INK_PAGE {
                return Err(lost());
            }
            let highlights = PageHighlights::parse(&bytes).map_err(|_| lost())?;
            if highlights
                .highlights()
                .iter()
                .flatten()
                .any(|h| h.rects.is_empty() && !h.text.is_empty())
            {
                return Err(lost());
            }
            Some(highlights)
        } else {
            None
        };
        let has_marks = page.as_ref().is_some_and(|page| {
            page.layers()
                .filter(|layer| layer.is_visible())
                .any(|layer| {
                    layer.strokes().any(|s| visible_stroke(&s.stroke()))
                        || layer
                            .highlights()
                            .any(|h| !h.highlight().rectangles.is_empty())
                })
        }) || highlights
            .as_ref()
            .is_some_and(|h| h.highlights().iter().flatten().any(|h| !h.rects.is_empty()));
        if !has_marks {
            continue;
        }
        let page_index = source_page(&content, page_id, position).ok_or_else(lost)?;
        let (width, height) = sizes.get(page_index).copied().flatten().ok_or_else(lost)?;
        let over = Over::PdfPage { width, height };
        let frame = match &page {
            Some(page) => page.frame(content.orientation(), over),
            None => PageGeometry::blank(DeviceModel::Rm110).frame(content.orientation(), over),
        }
        .ok_or_else(lost)?;
        let mut marks = Vec::new();
        if let Some(page) = &page {
            convert_page(page, &frame, &mut marks)?;
        }
        if let Some(highlights) = &highlights {
            for highlight in highlights.highlights().iter().flatten() {
                let color = rgb(highlight.color, None)?;
                for rect in &highlight.rects {
                    let rectangle = Rectangle {
                        x: rect.x.as_f64(),
                        y: rect.y.as_f64(),
                        width: rect.width.as_f64(),
                        height: rect.height.as_f64(),
                    };
                    marks.push(mapped(frame.highlight_rect(&rectangle), color));
                }
            }
        }
        pages.push(PageMarks { page_index, marks });
    }
    tokio::task::spawn_blocking(move || compose::compose(&source, &pages))
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| lost())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rmapi::DocumentKind;
    use rmapi::files::Orientation;
    use rmapi::files::page::{At, InstallId, Pen, PointBytes, TextOffset};
    use rmapi::files::{CrdtStamp, PageEntry, PageList, Timestamped};

    fn content_with_deleted(page: PageId) -> DocumentContent {
        let stamp = CrdtStamp::new(1, 1);
        let mut entry = PageEntry::new(page, Timestamped::new(stamp, "a".to_owned()));
        entry.deleted = Some(Timestamped::new(stamp, 1.into()));
        let list = PageList::new(
            Timestamped::new(stamp, String::new()),
            Timestamped::new(stamp, 0.into()),
            vec![entry],
        );
        let mut content = DocumentContent::new(DocumentKind::Pdf, PageIdSeed::random());
        content.set_page_list(Some(list));
        content
    }

    #[test]
    fn deleted_page_file_is_known() {
        let id = PageId::parse("11111111-1111-4111-8111-111111111111").unwrap();
        assert!(known_page(&content_with_deleted(id), &[], id));
    }

    #[test]
    fn unknown_page_file_is_rejected() {
        let id = PageId::parse("11111111-1111-4111-8111-111111111111").unwrap();
        let other = PageId::parse("22222222-2222-4222-8222-222222222222").unwrap();
        assert!(!known_page(&content_with_deleted(id), &[], other));
    }

    #[test]
    fn empty_stroke_is_not_visible() {
        let stroke = EncodedStroke::new(Pen::Fineliner2, Color::Black, PointBytes::Packed(&[]));
        assert!(!visible_stroke(&stroke));
    }

    fn page_with_pen(pen: Pen) -> Page {
        let mut page = Page::blank(DeviceModel::Rm110);
        let install = InstallId::parse("0f1e2d3c-4b5a-4968-8778-695a4b3c2d1e").unwrap();
        let points = [[0_u8; 14]];
        let stroke = EncodedStroke::new(pen, Color::Black, PointBytes::Packed(&points));
        page.edit_as(install)
            .unwrap()
            .drawing_layer()
            .unwrap()
            .add_stroke(At::End, &stroke)
            .unwrap();
        page
    }

    fn frame(page: &Page) -> Transform {
        page.frame(
            &Orientation::Portrait,
            Over::PdfPage {
                width: 400.0,
                height: 600.0,
            },
        )
        .unwrap()
    }

    #[test]
    fn eraser_is_not_converted_to_a_mark() {
        let page = page_with_pen(Pen::Eraser);
        let mut marks = Vec::new();
        assert!(convert_page(&page, &frame(&page), &mut marks).is_ok());
        assert!(marks.is_empty());
    }

    #[test]
    fn pen_stroke_is_converted_to_a_mark() {
        let page = page_with_pen(Pen::Fineliner2);
        let mut marks = Vec::new();
        assert!(convert_page(&page, &frame(&page), &mut marks).is_ok());
        assert!(matches!(marks.as_slice(), [Mark::Stroke { .. }]));
    }

    #[test]
    fn selection_rectangle_is_converted() {
        let page = Page::blank(DeviceModel::Rm110);
        let rect = Rectangle {
            x: 10.0,
            y: 20.0,
            width: 30.0,
            height: 40.0,
        };
        let mark = mapped(frame(&page).highlight_rect(&rect), [255, 255, 0]);
        assert!(matches!(mark, Mark::Highlight { width, height, .. } if width > 0.0 && height > 0.0));
    }

    #[test]
    fn typed_text_is_rejected() {
        let mut page = Page::blank(DeviceModel::Rm110);
        let install = InstallId::parse("0f1e2d3c-4b5a-4968-8778-695a4b3c2d1e").unwrap();
        let mut edit = page.edit_as(install).unwrap();
        edit.text()
            .or_create(DeviceModel::Rm110)
            .unwrap()
            .insert(TextOffset::START, "hello")
            .unwrap();
        drop(edit);
        assert!(matches!(count_page(&page), Err(ReturnError::MarksNotReproduced)));
    }

    #[test]
    fn per_page_ink_limit_is_enforced() {
        assert!(Budget::default().ink(MAX_INK_PAGE + 1).is_err());
    }

    #[test]
    fn document_ink_limit_is_enforced() {
        let mut budget = Budget::default();
        for _ in 0..4 {
            assert!(budget.ink(MAX_INK_PAGE).is_ok());
        }
        assert!(budget.ink(1).is_err());
    }

    #[test]
    fn unknown_color_is_rejected() {
        assert!(rgb(Color::from_code(999), None).is_err());
    }
}
