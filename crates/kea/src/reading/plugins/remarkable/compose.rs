use std::collections::{BTreeMap, HashSet};
use std::io::{self, Write};

use lopdf::content::{Content, Operation};
use lopdf::{DecompressError, Dictionary, Document, LoadOptions, Object, ObjectId, Stream, dictionary};

const MAX_INPUT: usize = 128 * 1024 * 1024;
const MAX_OUTPUT: usize = 128 * 1024 * 1024;
const MAX_STREAM: usize = 16 * 1024 * 1024;

#[derive(Clone, Debug)]
pub(super) struct PagePoint {
    pub(super) x: f32,
    pub(super) y: f32,
    pub(super) width: f32,
}

#[derive(Clone, Debug)]
pub(super) enum Mark {
    Stroke {
        points: Vec<PagePoint>,
        rgb: [u8; 3],
        highlighter: bool,
    },
    Highlight {
        x: f32,
        y: f32,
        width: f32,
        height: f32,
        rgb: [u8; 3],
    },
}

#[derive(Clone, Debug)]
pub(super) struct PageMarks {
    pub(super) page_index: usize,
    pub(super) marks: Vec<Mark>,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum ComposeError {
    #[error("PDF exceeds a composition limit")]
    Limit,
    #[error("PDF is encrypted")]
    Encrypted,
    #[error("invalid or unsupported PDF")]
    InvalidPdf,
    #[error("invalid or unsupported mark")]
    InvalidMark,
    #[error("mark refers to a missing or undrawable page")]
    InvalidPage,
}

type Result<T> = std::result::Result<T, ComposeError>;

fn pdf_error(error: lopdf::Error) -> ComposeError {
    match error {
        lopdf::Error::Decompress(DecompressError::MemoryLimitExceeded { .. }) => ComposeError::Limit,
        _ => ComposeError::InvalidPdf,
    }
}

fn load(bytes: &[u8]) -> Result<(Document, Vec<ObjectId>)> {
    if bytes.len() > MAX_INPUT {
        return Err(ComposeError::Limit);
    }
    let options = LoadOptions {
        strict: false,
        max_decompressed_size: Some(MAX_STREAM),
        ..Default::default()
    };
    let mut doc = Document::load_mem_with_options(bytes, options).map_err(pdf_error)?;
    if doc.trailer.has(b"Encrypt") || doc.was_encrypted() {
        return Err(ComposeError::Encrypted);
    }
    let root = doc
        .catalog()
        .and_then(|d| d.get(b"Pages"))
        .and_then(Object::as_reference)
        .map_err(|_| ComposeError::InvalidPdf)?;
    let mut stack = vec![(root, None)];
    let mut visited = HashSet::new();
    let mut pages = Vec::new();
    while let Some((id, parent)) = stack.pop() {
        if !visited.insert(id) {
            return Err(ComposeError::InvalidPdf);
        }
        if let Some(parent) = parent {
            doc.get_object_mut(id)
                .and_then(Object::as_dict_mut)
                .map_err(|_| ComposeError::InvalidPdf)?
                .set("Parent", parent);
        }
        let node = doc
            .get_dictionary(id)
            .map_err(|_| ComposeError::InvalidPdf)?;
        match node.get_type().map_err(|_| ComposeError::InvalidPdf)? {
            b"Page" => {
                pages.push(id);
            }
            b"Pages" => {
                let kids = node
                    .get(b"Kids")
                    .and_then(Object::as_array)
                    .map_err(|_| ComposeError::InvalidPdf)?;
                for kid in kids.iter().rev() {
                    stack.push((kid.as_reference().map_err(|_| ComposeError::InvalidPdf)?, Some(id)));
                }
            }
            _ => return Err(ComposeError::InvalidPdf),
        }
    }
    Ok((doc, pages))
}

fn inherited<'a>(doc: &'a Document, mut id: ObjectId, key: &[u8]) -> Result<Option<&'a Object>> {
    let mut seen = HashSet::new();
    loop {
        if !seen.insert(id) {
            return Err(ComposeError::InvalidPage);
        }
        let node = doc
            .get_dictionary(id)
            .map_err(|_| ComposeError::InvalidPage)?;
        if let Ok(value) = node.get(key) {
            return doc
                .dereference(value)
                .map(|(_, obj)| Some(obj))
                .map_err(|_| ComposeError::InvalidPage);
        }
        match node.get(b"Parent") {
            Ok(parent) => {
                id = parent
                    .as_reference()
                    .map_err(|_| ComposeError::InvalidPage)?
            }
            Err(_) => return Ok(None),
        }
    }
}

#[derive(Clone, Copy)]
struct Geometry {
    x0: f32,
    y0: f32,
    x1: f32,
    y1: f32,
    rotation: i64,
}

impl Geometry {
    fn point(self, x: f32, y: f32) -> (f32, f32) {
        match self.rotation {
            0 => (self.x0 + x, self.y1 - y),
            90 => (self.x0 + y, self.y0 + x),
            180 => (self.x1 - x, self.y0 + y),
            _ => (self.x1 - y, self.y1 - x),
        }
    }
}

fn box_values(object: &Object) -> Result<[f32; 4]> {
    let a = object.as_array().map_err(|_| ComposeError::InvalidPage)?;
    if a.len() != 4 {
        return Err(ComposeError::InvalidPage);
    }
    let mut values = [0.0; 4];
    for (value, object) in values.iter_mut().zip(a) {
        *value = object.as_float().map_err(|_| ComposeError::InvalidPage)?;
        if !value.is_finite() {
            return Err(ComposeError::InvalidPage);
        }
    }
    let [x0, y0, x1, y1] = values;
    let normalized = [x0.min(x1), y0.min(y1), x0.max(x1), y0.max(y1)];
    if normalized[0] == normalized[2] || normalized[1] == normalized[3] {
        return Err(ComposeError::InvalidPage);
    }
    Ok(normalized)
}

fn geometry(doc: &Document, id: ObjectId) -> Result<Geometry> {
    let media = box_values(inherited(doc, id, b"MediaBox")?.ok_or(ComposeError::InvalidPage)?)?;
    let crop = match inherited(doc, id, b"CropBox")? {
        Some(crop) => box_values(crop)?,
        None => media,
    };
    let [x0, y0, x1, y1] = [
        media[0].max(crop[0]),
        media[1].max(crop[1]),
        media[2].min(crop[2]),
        media[3].min(crop[3]),
    ];
    if x0 >= x1 || y0 >= y1 || !(x1 - x0).is_finite() || !(y1 - y0).is_finite() {
        return Err(ComposeError::InvalidPage);
    }
    let rotation = inherited(doc, id, b"Rotate")?
        .map(|o| o.as_i64().map_err(|_| ComposeError::InvalidPage))
        .transpose()?
        .unwrap_or(0)
        .rem_euclid(360);
    if !matches!(rotation, 0 | 90 | 180 | 270) {
        return Err(ComposeError::InvalidPage);
    }
    if let Some(unit) = inherited(doc, id, b"UserUnit")?
        && unit.as_float().map_err(|_| ComposeError::InvalidPage)? != 1.0
    {
        return Err(ComposeError::InvalidPage);
    }
    Ok(Geometry {
        x0,
        y0,
        x1,
        y1,
        rotation,
    })
}

fn resources(doc: &mut Document, id: ObjectId) -> Result<Vec<u8>> {
    let mut resources = match inherited(doc, id, b"Resources")? {
        Some(obj) => obj
            .as_dict()
            .map_err(|_| ComposeError::InvalidPage)?
            .clone(),
        None => Dictionary::new(),
    };
    let mut states = match resources.get(b"ExtGState") {
        Ok(obj) => doc
            .dereference(obj)
            .and_then(|(_, obj)| obj.as_dict())
            .map_err(|_| ComposeError::InvalidPage)?
            .clone(),
        Err(_) => Dictionary::new(),
    };
    let mut index = 0usize;
    let name = loop {
        let candidate = format!("HiruMark{index}").into_bytes();
        if !states.has(&candidate) {
            break candidate;
        }
        index = index.checked_add(1).ok_or(ComposeError::Limit)?;
    };
    states.set(
        name.clone(),
        dictionary! { "Type" => "ExtGState", "CA" => 0.35, "ca" => 0.35 },
    );
    resources.set("ExtGState", states);
    doc.get_object_mut(id)
        .and_then(Object::as_dict_mut)
        .map_err(|_| ComposeError::InvalidPage)?
        .set("Resources", resources);
    Ok(name)
}

fn operation(op: &str, values: impl IntoIterator<Item = f32>) -> Operation {
    Operation::new(op, values.into_iter().map(Object::from).collect())
}

fn draw(marks: &[&Mark], geo: Geometry, state: &[u8], open_states: usize) -> Result<Vec<u8>> {
    let mut ops = Vec::new();
    for _ in 0..=open_states {
        ops.push(Operation::new("Q", vec![]));
    }
    for mark in marks {
        ops.push(Operation::new("q", vec![]));
        match mark {
            Mark::Stroke {
                points,
                rgb,
                highlighter,
            } => {
                if points.is_empty() {
                    return Err(ComposeError::InvalidMark);
                }
                if *highlighter {
                    ops.push(Operation::new("gs", vec![Object::Name(state.to_vec())]));
                }
                ops.push(operation("RG", rgb.iter().map(|v| f32::from(*v) / 255.0)));
                ops.push(Operation::new("J", vec![1.into()]));
                ops.push(Operation::new("d", vec![Object::Array(Vec::new()), 0.into()]));
                for point in points {
                    if !point.x.is_finite() || !point.y.is_finite() || !point.width.is_finite() || point.width < 0.0 {
                        return Err(ComposeError::InvalidMark);
                    }
                    let (x, y) = geo.point(point.x, point.y);
                    if !x.is_finite() || !y.is_finite() {
                        return Err(ComposeError::InvalidMark);
                    }
                }
                for pair in points.windows(2) {
                    let (x0, y0) = geo.point(pair[0].x, pair[0].y);
                    let (x1, y1) = geo.point(pair[1].x, pair[1].y);
                    ops.push(operation("w", [pair[0].width / 2.0 + pair[1].width / 2.0]));
                    ops.push(operation("m", [x0, y0]));
                    ops.push(operation("l", [x1, y1]));
                    ops.push(Operation::new("S", vec![]));
                }
                if points.len() == 1 {
                    let p = &points[0];
                    let (x, y) = geo.point(p.x, p.y);
                    ops.push(operation("w", [p.width]));
                    ops.push(operation("m", [x, y]));
                    ops.push(operation("l", [x, y]));
                    ops.push(Operation::new("S", vec![]));
                }
            }
            Mark::Highlight {
                x,
                y,
                width,
                height,
                rgb,
            } => {
                if ![x, y, width, height].iter().all(|v| v.is_finite()) || *width <= 0.0 || *height <= 0.0 {
                    return Err(ComposeError::InvalidMark);
                }
                ops.push(Operation::new("gs", vec![Object::Name(state.to_vec())]));
                ops.push(operation("rg", rgb.iter().map(|v| f32::from(*v) / 255.0)));
                for (i, (px, py)) in [
                    (*x, *y),
                    (*x + *width, *y),
                    (*x + *width, *y + *height),
                    (*x, *y + *height),
                ]
                .into_iter()
                .enumerate()
                {
                    let (px, py) = geo.point(px, py);
                    if !px.is_finite() || !py.is_finite() {
                        return Err(ComposeError::InvalidMark);
                    }
                    ops.push(operation(if i == 0 { "m" } else { "l" }, [px, py]));
                }
                ops.push(Operation::new("h", vec![]));
                ops.push(Operation::new("f", vec![]));
            }
        }
        ops.push(Operation::new("Q", vec![]));
    }
    Content { operations: ops }
        .encode()
        .map_err(|_| ComposeError::InvalidMark)
}

struct BoundedOutput(Vec<u8>);
impl Write for BoundedOutput {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.0.len().saturating_add(bytes.len()) > MAX_OUTPUT {
            return Err(io::Error::other("output limit"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn ensure_drawable(doc: &Document, id: ObjectId) -> Result<usize> {
    let page = doc
        .get_dictionary(id)
        .map_err(|_| ComposeError::InvalidPage)?;
    if let Ok(contents) = page.get(b"Contents") {
        if !matches!(contents, Object::Reference(_) | Object::Array(_)) {
            return Err(ComposeError::InvalidPage);
        }
        let (_, contents) = doc
            .dereference(contents)
            .map_err(|_| ComposeError::InvalidPage)?;
        match contents {
            Object::Stream(_) => {}
            Object::Array(items) => {
                for item in items {
                    if !matches!(item, Object::Reference(_)) {
                        return Err(ComposeError::InvalidPage);
                    }
                    doc.dereference(item)
                        .and_then(|(_, value)| value.as_stream())
                        .map_err(|_| ComposeError::InvalidPage)?;
                }
            }
            _ => return Err(ComposeError::InvalidPage),
        }
    }
    if doc.get_page_contents(id).is_empty() {
        return Ok(0);
    }
    let bytes = doc
        .get_page_content_with_limit(id, MAX_STREAM)
        .map_err(pdf_error)?;
    let content = Content::decode(&bytes).map_err(|_| ComposeError::InvalidPage)?;
    let mut depth = 0usize;
    let mut in_text = false;
    let mut path_open = false;
    for op in content.operations {
        match op.operator.as_str() {
            "q" => depth = depth.checked_add(1).ok_or(ComposeError::Limit)?,
            "Q" => depth = depth.checked_sub(1).ok_or(ComposeError::InvalidPage)?,
            "BT" if !in_text => in_text = true,
            "ET" if in_text => in_text = false,
            "BT" | "ET" => return Err(ComposeError::InvalidPage),
            "m" | "l" | "c" | "v" | "y" | "re" | "h" => path_open = true,
            "S" | "s" | "f" | "F" | "f*" | "B" | "B*" | "b" | "b*" | "n" => path_open = false,
            _ => {}
        }
    }
    if in_text || path_open {
        return Err(ComposeError::InvalidPage);
    }
    Ok(depth)
}

pub(super) fn compose(source: &[u8], pages: &[PageMarks]) -> Result<Vec<u8>> {
    let (mut doc, page_ids) = load(source)?;
    let mut by_page: BTreeMap<usize, Vec<&Mark>> = BTreeMap::new();
    for page in pages {
        if page.page_index >= page_ids.len() && !page.marks.is_empty() {
            return Err(ComposeError::InvalidPage);
        }
        if page.marks.is_empty() {
            continue;
        }
        by_page
            .entry(page.page_index)
            .or_default()
            .extend(&page.marks);
    }
    if by_page.is_empty() {
        return Ok(source.to_vec());
    }
    if doc.version.as_str() < "1.4" {
        doc.version = "1.4".to_owned();
    }
    for (&index, marks) in &by_page {
        let id = page_ids[index];
        let geo = geometry(&doc, id)?;
        let open_states = ensure_drawable(&doc, id)?;
        let original = doc.get_page_contents(id);
        let state = resources(&mut doc, id)?;
        let content = draw(marks, geo, &state, open_states)?;
        let guard = doc
            .try_add_object(Stream::new(dictionary! {}, b"q\n".to_vec()))
            .map_err(|_| ComposeError::Limit)?;
        let marks_stream = doc
            .try_add_object(Stream::new(dictionary! {}, content))
            .map_err(|_| ComposeError::Limit)?;
        let mut contents = Vec::with_capacity(original.len() + 2);
        contents.push(Object::Reference(guard));
        contents.extend(original.into_iter().map(Object::Reference));
        contents.push(Object::Reference(marks_stream));
        doc.get_object_mut(id)
            .and_then(Object::as_dict_mut)
            .map_err(|_| ComposeError::InvalidPage)?
            .set("Contents", contents);
    }
    let mut out = BoundedOutput(Vec::new());
    doc.save_to(&mut out).map_err(|_| ComposeError::Limit)?;
    Ok(out.0)
}

pub(super) fn page_sizes(source: &[u8]) -> Result<Vec<Option<(f32, f32)>>> {
    let (doc, pages) = load(source)?;
    Ok(pages
        .into_iter()
        .map(|id| {
            geometry(&doc, id).ok().map(|geo| {
                let size = (geo.x1 - geo.x0, geo.y1 - geo.y0);
                if matches!(geo.rotation, 90 | 270) {
                    (size.1, size.0)
                } else {
                    size
                }
            })
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn sample() -> Vec<u8> {
        let mut doc = Document::with_version("1.5");
        let root = doc.new_object_id();
        let content = doc.add_object(Stream::new(dictionary! {}, b"q Q\n".to_vec()));
        let page = doc.add_object(dictionary! {
            "Type" => "Page", "Parent" => root, "Contents" => content,
            "MediaBox" => vec![0.into(), 0.into(), 200.into(), 300.into()],
        });
        doc.objects.insert(
            root,
            Object::Dictionary(dictionary! {
                "Type" => "Pages", "Kids" => vec![page.into()], "Count" => 1,
            }),
        );
        let catalog = doc.add_object(dictionary! { "Type" => "Catalog", "Pages" => root });
        doc.trailer.set("Root", catalog);
        let mut bytes = Vec::new();
        doc.save_to(&mut bytes).unwrap();
        bytes
    }

    fn highlight() -> Mark {
        Mark::Highlight {
            x: 10.0,
            y: 20.0,
            width: 30.0,
            height: 12.0,
            rgb: [255, 255, 0],
        }
    }

    fn with_content(extra: &[u8]) -> Vec<u8> {
        let (mut doc, pages) = load(&sample()).unwrap();
        doc.add_page_contents(pages[0], extra.to_vec()).unwrap();
        let mut bytes = Vec::new();
        doc.save_to(&mut bytes).unwrap();
        bytes
    }

    fn marked(source: &[u8], mark: Mark) -> Vec<u8> {
        compose(
            source,
            &[PageMarks {
                page_index: 0,
                marks: vec![mark],
            }],
        )
        .unwrap()
    }

    fn output_streams(source: &[u8]) -> (Document, Vec<ObjectId>) {
        let (doc, pages) = load(source).unwrap();
        let streams = doc.get_page_contents(pages[0]);
        (doc, streams)
    }

    fn sample_stroke() -> Mark {
        Mark::Stroke {
            points: vec![
                PagePoint {
                    x: 5.0,
                    y: 5.0,
                    width: 2.0,
                },
                PagePoint {
                    x: 15.0,
                    y: 10.0,
                    width: 4.0,
                },
            ],
            rgb: [50, 100, 150],
            highlighter: true,
        }
    }

    #[test]
    fn page_size_matches_unrotated_box() {
        assert_eq!(page_sizes(&sample()).unwrap(), vec![Some((200.0, 300.0))]);
    }

    #[test]
    fn rotated_page_size_is_swapped() {
        let (mut doc, pages) = load(&sample()).unwrap();
        doc.get_object_mut(pages[0])
            .unwrap()
            .as_dict_mut()
            .unwrap()
            .set("Rotate", 90);
        let mut bytes = Vec::new();
        doc.save_to(&mut bytes).unwrap();
        assert_eq!(page_sizes(&bytes).unwrap(), vec![Some((300.0, 200.0))]);
    }

    fn mark_operations(source: &[u8], mark: Mark) -> Vec<Operation> {
        let (doc, streams) = output_streams(&marked(source, mark));
        let bytes = doc
            .get_object(*streams.last().unwrap())
            .unwrap()
            .as_stream()
            .unwrap()
            .get_plain_content()
            .unwrap();
        Content::decode(&bytes).unwrap().operations
    }

    #[test]
    fn unmarked_source_is_unchanged() {
        let source = sample();
        assert_eq!(compose(&source, &[]).unwrap(), source);
    }

    #[test]
    fn malformed_unmarked_source_is_rejected() {
        assert!(compose(b"%PDF-1.5\n", &[]).is_err());
    }

    #[test]
    fn appends_one_stream_preserving_original() {
        let source = sample();
        let (original, pages) = load(&source).unwrap();
        let old_id = original.get_page_contents(pages[0])[0];
        let old = original
            .get_object(old_id)
            .unwrap()
            .as_stream()
            .unwrap()
            .content
            .clone();
        let result = compose(
            &source,
            &[PageMarks {
                page_index: 0,
                marks: vec![highlight(), highlight()],
            }],
        )
        .unwrap();
        let (doc, pages) = load(&result).unwrap();
        let streams = doc.get_page_contents(pages[0]);
        assert_eq!(streams.len(), 3);
        assert_eq!(
            doc.get_object(streams[1])
                .unwrap()
                .as_stream()
                .unwrap()
                .content,
            old
        );
        let added = doc
            .get_object(streams[2])
            .unwrap()
            .as_stream()
            .unwrap()
            .get_plain_content()
            .unwrap();
        assert!(
            Content::decode(&added)
                .unwrap()
                .operations
                .iter()
                .any(|op| op.operator == "f")
        );
    }

    #[test]
    fn rejects_missing_page() {
        let source = sample();
        assert!(matches!(
            compose(
                &source,
                &[PageMarks {
                    page_index: 1,
                    marks: vec![highlight()]
                }]
            ),
            Err(ComposeError::InvalidPage)
        ));
    }

    #[test]
    fn rejects_empty_stroke() {
        let source = sample();
        let empty = Mark::Stroke {
            points: vec![],
            rgb: [0, 0, 0],
            highlighter: false,
        };
        assert!(matches!(
            compose(
                &source,
                &[PageMarks {
                    page_index: 0,
                    marks: vec![empty]
                }]
            ),
            Err(ComposeError::InvalidMark)
        ));
    }

    #[test]
    fn accepts_zero_width_stroke_point() {
        let mark = Mark::Stroke {
            points: vec![PagePoint {
                x: 5.0,
                y: 5.0,
                width: 0.0,
            }],
            rgb: [0, 0, 0],
            highlighter: false,
        };
        assert!(
            compose(
                &sample(),
                &[PageMarks {
                    page_index: 0,
                    marks: vec![mark]
                }]
            )
            .is_ok()
        );
    }

    #[test]
    fn rejects_negative_width_stroke_point() {
        let mark = Mark::Stroke {
            points: vec![PagePoint {
                x: 5.0,
                y: 5.0,
                width: -1.0,
            }],
            rgb: [0, 0, 0],
            highlighter: false,
        };
        assert!(matches!(
            compose(
                &sample(),
                &[PageMarks {
                    page_index: 0,
                    marks: vec![mark]
                }]
            ),
            Err(ComposeError::InvalidMark)
        ));
    }

    #[test]
    fn rejects_nonfinite_width_stroke_point() {
        let mark = Mark::Stroke {
            points: vec![PagePoint {
                x: 5.0,
                y: 5.0,
                width: f32::NAN,
            }],
            rgb: [0, 0, 0],
            highlighter: false,
        };
        assert!(matches!(
            compose(
                &sample(),
                &[PageMarks {
                    page_index: 0,
                    marks: vec![mark]
                }]
            ),
            Err(ComposeError::InvalidMark)
        ));
    }

    #[test]
    fn rotation_maps_top_left_to_the_correct_corner() {
        let mut geo = Geometry {
            x0: 10.0,
            y0: 20.0,
            x1: 110.0,
            y1: 220.0,
            rotation: 0,
        };
        assert_eq!(geo.point(0.0, 0.0), (10.0, 220.0));
        geo.rotation = 90;
        assert_eq!(geo.point(0.0, 0.0), (10.0, 20.0));
        geo.rotation = 180;
        assert_eq!(geo.point(0.0, 0.0), (110.0, 20.0));
        geo.rotation = 270;
        assert_eq!(geo.point(0.0, 0.0), (110.0, 220.0));
    }

    #[test]
    fn stroke_uses_point_widths() {
        let ops = mark_operations(&sample(), sample_stroke());
        assert!(
            ops.iter()
                .any(|op| op.operator == "w" && op.operands[0].as_float().unwrap() == 3.0)
        );
    }

    #[test]
    fn highlighter_uses_transparency_state() {
        let ops = mark_operations(&sample(), sample_stroke());
        assert!(ops.iter().any(|op| op.operator == "gs"));
    }

    #[test]
    fn rejects_nonfinite_marks() {
        let source = sample();
        let mark = Mark::Highlight {
            x: f32::NAN,
            y: 0.0,
            width: 1.0,
            height: 1.0,
            rgb: [0, 0, 0],
        };
        assert!(matches!(
            compose(
                &source,
                &[PageMarks {
                    page_index: 0,
                    marks: vec![mark]
                }]
            ),
            Err(ComposeError::InvalidMark)
        ));
    }

    #[test]
    fn accepts_highlight_crossing_page_edge() {
        let source = sample();
        let mark = Mark::Highlight {
            x: 199.0,
            y: 0.0,
            width: 10.0,
            height: 1.0,
            rgb: [0, 0, 0],
        };
        assert!(!mark_operations(&source, mark).is_empty());
    }

    #[test]
    fn stroke_crossing_edge_keeps_coordinates() {
        let mark = Mark::Stroke {
            points: vec![
                PagePoint {
                    x: 190.0,
                    y: 5.0,
                    width: 2.0,
                },
                PagePoint {
                    x: 210.0,
                    y: 5.0,
                    width: 2.0,
                },
            ],
            rgb: [0, 0, 0],
            highlighter: false,
        };
        let ops = mark_operations(&sample(), mark);
        assert!(
            ops.iter()
                .any(|op| op.operator == "l" && op.operands[0].as_float().unwrap() == 210.0)
        );
    }

    #[test]
    fn incorrect_page_count_is_accepted() {
        let (mut doc, pages) = load(&sample()).unwrap();
        let root = doc
            .get_dictionary(pages[0])
            .unwrap()
            .get(b"Parent")
            .unwrap()
            .as_reference()
            .unwrap();
        doc.get_object_mut(root)
            .unwrap()
            .as_dict_mut()
            .unwrap()
            .set("Count", 99);
        let mut source = Vec::new();
        doc.save_to(&mut source).unwrap();
        assert!(!marked(&source, highlight()).is_empty());
    }

    #[test]
    fn incorrect_parent_is_repaired_from_page_tree() {
        let (mut doc, pages) = load(&sample()).unwrap();
        doc.get_object_mut(pages[0])
            .unwrap()
            .as_dict_mut()
            .unwrap()
            .set("Parent", Object::Reference((9999, 0)));
        let mut source = Vec::new();
        doc.save_to(&mut source).unwrap();
        assert!(!marked(&source, highlight()).is_empty());
    }

    #[test]
    fn recovered_xref_composes() {
        let mut source = sample();
        let start = source
            .windows(b"startxref\n".len())
            .rposition(|w| w == b"startxref\n")
            .unwrap()
            + b"startxref\n".len();
        let end = start + source[start..].iter().position(|b| *b == b'\n').unwrap();
        source.splice(start..end, b"0".iter().copied());
        let (doc, _) = load(&source).unwrap();
        assert!(doc.xref_recovery.is_some());
        assert!(!marked(&source, highlight()).is_empty());
    }

    #[test]
    fn unresolved_page_kid_is_rejected() {
        let (mut doc, pages) = load(&sample()).unwrap();
        let root = doc
            .get_dictionary(pages[0])
            .unwrap()
            .get(b"Parent")
            .unwrap()
            .as_reference()
            .unwrap();
        doc.get_object_mut(root)
            .unwrap()
            .as_dict_mut()
            .unwrap()
            .set("Kids", vec![Object::Reference((9999, 0))]);
        let mut source = Vec::new();
        doc.save_to(&mut source).unwrap();
        assert!(compose(&source, &[]).is_err());
    }

    #[test]
    fn broken_unmarked_page_does_not_block_marks() {
        let (mut doc, pages) = load(&sample()).unwrap();
        let root = doc
            .get_dictionary(pages[0])
            .unwrap()
            .get(b"Parent")
            .unwrap()
            .as_reference()
            .unwrap();
        let other = doc.add_object(dictionary! { "Type" => "Page", "Parent" => root, "Contents" => 123 });
        doc.get_object_mut(root)
            .unwrap()
            .as_dict_mut()
            .unwrap()
            .set("Kids", vec![Object::Reference(pages[0]), Object::Reference(other)]);
        let mut source = Vec::new();
        doc.save_to(&mut source).unwrap();
        assert!(!marked(&source, highlight()).is_empty());
        assert_eq!(page_sizes(&source).unwrap()[1], None);
    }

    #[test]
    fn jpeg_image_stream_is_preserved() {
        let (mut doc, pages) = load(&sample()).unwrap();
        // A one-pixel grayscale baseline JPEG, with zero DC and an EOB AC code.
        let mut jpeg = vec![0xff, 0xd8, 0xff, 0xdb, 0x00, 0x43, 0x00];
        jpeg.extend([1; 64]);
        jpeg.extend([
            0xff, 0xc0, 0x00, 0x0b, 0x08, 0x00, 0x01, 0x00, 0x01, 0x01, 0x01, 0x11, 0x00,
        ]);
        for table in [0x00, 0x10] {
            jpeg.extend([0xff, 0xc4, 0x00, 0x14, table, 0x01]);
            jpeg.extend([0; 15]);
            jpeg.push(0);
        }
        jpeg.extend([
            0xff, 0xda, 0x00, 0x08, 0x01, 0x01, 0x00, 0x00, 0x3f, 0x00, 0x3f, 0xff, 0xd9,
        ]);
        let image = doc.add_object(Stream::new(
            dictionary! {
                "Type" => "XObject", "Subtype" => "Image", "Width" => 1, "Height" => 1,
                "ColorSpace" => "DeviceGray", "BitsPerComponent" => 8, "Filter" => "DCTDecode",
            },
            jpeg.clone(),
        ));
        doc.get_object_mut(pages[0])
            .unwrap()
            .as_dict_mut()
            .unwrap()
            .set(
                "Resources",
                dictionary! {
                    "XObject" => dictionary! { "Im0" => image },
                },
            );
        doc.add_page_contents(pages[0], b"q /Im0 Do Q\n".to_vec())
            .unwrap();
        let mut source = Vec::new();
        doc.save_to(&mut source).unwrap();
        let output = marked(&source, highlight());
        let (result, _) = load(&output).unwrap();
        assert_eq!(
            result
                .get_object(image)
                .unwrap()
                .as_stream()
                .unwrap()
                .content,
            jpeg
        );
    }

    #[test]
    fn top_level_transform_is_isolated() {
        let source = with_content(b"1 0 0 1 10 10 cm\n");
        let (doc, streams) = output_streams(&marked(&source, highlight()));
        let guard = doc
            .get_object(streams[0])
            .unwrap()
            .as_stream()
            .unwrap()
            .get_plain_content()
            .unwrap();
        let marks = doc
            .get_object(*streams.last().unwrap())
            .unwrap()
            .as_stream()
            .unwrap()
            .get_plain_content()
            .unwrap();
        assert_eq!(guard, b"q\n");
        assert!(marks.starts_with(b"Q\n"));
    }

    #[test]
    fn unclosed_saved_state_is_restored() {
        let source = with_content(b"q\n");
        let ops = mark_operations(&source, highlight());
        assert_eq!(
            ops.iter()
                .take(2)
                .map(|op| op.operator.as_str())
                .collect::<Vec<_>>(),
            ["Q", "Q"]
        );
    }

    #[test]
    fn unmatched_restore_is_rejected() {
        let source = with_content(b"Q\n");
        assert!(matches!(
            compose(
                &source,
                &[PageMarks {
                    page_index: 0,
                    marks: vec![highlight()]
                }]
            ),
            Err(ComposeError::InvalidPage)
        ));
    }

    #[test]
    fn unclosed_text_is_rejected() {
        let source = with_content(b"BT\n");
        assert!(matches!(
            compose(
                &source,
                &[PageMarks {
                    page_index: 0,
                    marks: vec![highlight()]
                }]
            ),
            Err(ComposeError::InvalidPage)
        ));
    }

    #[test]
    fn unfinished_path_is_rejected() {
        let source = with_content(b"1 1 m\n");
        assert!(matches!(
            compose(
                &source,
                &[PageMarks {
                    page_index: 0,
                    marks: vec![highlight()]
                }]
            ),
            Err(ComposeError::InvalidPage)
        ));
    }

    #[test]
    fn reversed_media_box_is_accepted() {
        let (mut doc, pages) = load(&sample()).unwrap();
        doc.get_object_mut(pages[0])
            .unwrap()
            .as_dict_mut()
            .unwrap()
            .set("MediaBox", vec![200.into(), 300.into(), 0.into(), 0.into()]);
        let mut source = Vec::new();
        doc.save_to(&mut source).unwrap();
        assert!(
            compose(
                &source,
                &[PageMarks {
                    page_index: 0,
                    marks: vec![highlight()]
                }]
            )
            .is_ok()
        );
    }

    #[test]
    fn shared_contents_array_is_not_changed_for_other_pages() {
        let (mut doc, pages) = load(&sample()).unwrap();
        let original = doc.get_page_contents(pages[0])[0];
        let shared = doc.add_object(Object::Array(vec![Object::Reference(original)]));
        let root = doc
            .get_dictionary(pages[0])
            .unwrap()
            .get(b"Parent")
            .unwrap()
            .as_reference()
            .unwrap();
        doc.get_object_mut(pages[0])
            .unwrap()
            .as_dict_mut()
            .unwrap()
            .set("Contents", shared);
        let other = doc.add_object(dictionary! {
            "Type" => "Page", "Parent" => root, "Contents" => shared,
            "MediaBox" => vec![0.into(), 0.into(), 200.into(), 300.into()],
        });
        let root_dict = doc.get_object_mut(root).unwrap().as_dict_mut().unwrap();
        root_dict.set("Kids", vec![Object::Reference(pages[0]), Object::Reference(other)]);
        root_dict.set("Count", 2);
        let mut source = Vec::new();
        doc.save_to(&mut source).unwrap();
        let output = marked(&source, highlight());
        let (doc, pages) = load(&output).unwrap();
        assert_eq!(
            doc.get_dictionary(pages[1])
                .unwrap()
                .get(b"Contents")
                .unwrap()
                .as_reference()
                .unwrap(),
            shared
        );
        assert_eq!(
            doc.get_object(shared).unwrap().as_array().unwrap(),
            &vec![Object::Reference(original)]
        );
    }
}
